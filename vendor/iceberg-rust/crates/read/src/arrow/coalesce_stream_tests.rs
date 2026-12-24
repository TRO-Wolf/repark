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

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::{StreamExt, stream};
use repark_iceberg_error::{Error, ErrorKind, Result};

use super::CoalescedStream;

fn batch(start: i64, rows: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let values: ArrayRef = Arc::new(Int64Array::from((start..start + rows).collect::<Vec<_>>()));
    RecordBatch::try_new(schema, vec![values]).expect("batch")
}

fn values(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("long")
                .values()
                .to_vec()
        })
        .collect()
}

async fn collect(inputs: Vec<Result<RecordBatch>>, target: usize) -> Vec<Result<RecordBatch>> {
    CoalescedStream::new(stream::iter(inputs), target)
        .collect::<Vec<_>>()
        .await
}

#[tokio::test]
async fn small_batches_are_joined_in_order_up_to_the_target() {
    let inputs = (0..10).map(|i| Ok(batch(i * 3, 3))).collect();
    let out: Vec<RecordBatch> = collect(inputs, 8)
        .await
        .into_iter()
        .map(|batch| batch.expect("batch"))
        .collect();
    assert_eq!(
        out.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
        vec![8, 8, 8, 6]
    );
    assert_eq!(values(&out), (0..30).collect::<Vec<_>>());
}

#[tokio::test]
async fn large_batches_pass_through_and_keep_their_place() {
    let inputs = vec![Ok(batch(0, 100)), Ok(batch(100, 2)), Ok(batch(102, 1))];
    let out: Vec<RecordBatch> = collect(inputs, 8)
        .await
        .into_iter()
        .map(|batch| batch.expect("batch"))
        .collect();
    assert_eq!(values(&out), (0..103).collect::<Vec<_>>());
    assert_eq!(
        out.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
        vec![100, 3]
    );
}

#[tokio::test]
async fn an_error_is_passed_on_and_the_rows_before_it_are_kept() {
    let inputs = vec![
        Ok(batch(0, 3)),
        Err(Error::new(ErrorKind::Unexpected, "planted")),
        Ok(batch(3, 3)),
    ];
    let out = collect(inputs, 8).await;
    assert!(out.iter().any(Result::is_err));
    let rows: Vec<RecordBatch> = out.into_iter().filter_map(Result::ok).collect();
    assert_eq!(values(&rows), (0..6).collect::<Vec<_>>());
}

#[tokio::test]
async fn an_empty_stream_yields_nothing() {
    assert!(collect(Vec::new(), 8).await.is_empty());
    let out = collect(vec![Ok(batch(0, 0))], 8).await;
    assert!(
        out.iter()
            .all(|batch| batch.as_ref().is_ok_and(|b| b.num_rows() == 0))
    );
}
