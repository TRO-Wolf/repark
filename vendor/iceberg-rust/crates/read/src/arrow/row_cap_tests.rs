// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::{StreamExt, TryStreamExt, stream};
use repark_iceberg_error::{Error, ErrorKind, Result};

use super::RowCapStream;
use crate::scan::ArrowRecordBatchStream;

fn batch(start: i64, rows: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let values: ArrayRef = Arc::new(Int64Array::from((start..start + rows).collect::<Vec<_>>()));
    RecordBatch::try_new(schema, vec![values]).expect("batch")
}

fn counted(sizes: &[i64], pulled: &Arc<AtomicUsize>) -> ArrowRecordBatchStream {
    let mut start = 0;
    let batches: Vec<Result<RecordBatch>> = sizes
        .iter()
        .map(|rows| {
            let made = batch(start, *rows);
            start += rows;
            Ok(made)
        })
        .collect();
    let pulled = Arc::clone(pulled);
    stream::iter(batches)
        .inspect(move |_| {
            pulled.fetch_add(1, Ordering::SeqCst);
        })
        .boxed()
}

fn values(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64");
            column.values().to_vec()
        })
        .collect()
}

async fn capped(sizes: &[i64], cap: usize) -> (Vec<i64>, usize) {
    let pulled = Arc::new(AtomicUsize::new(0));
    let batches: Vec<RecordBatch> = RowCapStream::new(counted(sizes, &pulled), cap)
        .try_collect()
        .await
        .expect("capped stream");
    (values(&batches), pulled.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_cap_inside_the_first_batch_slices_it_and_pulls_nothing_more() {
    let (rows, pulled) = capped(&[10, 10, 10], 3).await;
    assert_eq!(rows, vec![0, 1, 2]);
    assert_eq!(pulled, 1);
}

#[tokio::test]
async fn a_cap_across_batches_keeps_the_first_rows_in_order() {
    let (rows, pulled) = capped(&[4, 4, 4, 4], 10).await;
    assert_eq!(rows, (0..10).collect::<Vec<_>>());
    assert_eq!(pulled, 3);
}

#[tokio::test]
async fn a_cap_on_a_batch_boundary_stops_without_another_pull() {
    let (rows, pulled) = capped(&[5, 5, 5], 10).await;
    assert_eq!(rows, (0..10).collect::<Vec<_>>());
    assert_eq!(pulled, 2);
}

#[tokio::test]
async fn a_cap_beyond_the_rows_returns_every_row() {
    let (rows, pulled) = capped(&[3, 0, 2], 100).await;
    assert_eq!(rows, (0..5).collect::<Vec<_>>());
    assert_eq!(pulled, 3);
}

#[tokio::test]
async fn empty_batches_before_the_cap_pass_and_do_not_count() {
    let (rows, pulled) = capped(&[0, 0, 2, 0, 3], 4).await;
    assert_eq!(rows, vec![0, 1, 2, 3]);
    assert_eq!(pulled, 5);
}

#[tokio::test]
async fn a_zero_cap_never_pulls() {
    let (rows, pulled) = capped(&[3, 3], 0).await;
    assert!(rows.is_empty());
    assert_eq!(pulled, 0);
}

#[tokio::test]
async fn an_error_before_the_cap_reaches_the_reader() {
    let inner: ArrowRecordBatchStream = stream::iter(vec![
        Ok(batch(0, 2)),
        Err(Error::new(ErrorKind::Unexpected, "planted read failure")),
        Ok(batch(2, 2)),
    ])
    .boxed();
    let outcome: Result<Vec<RecordBatch>> = RowCapStream::new(inner, 3).try_collect().await;
    let error = outcome.expect_err("the error must surface");
    assert!(
        error.to_string().contains("planted read failure"),
        "{error}"
    );
}
