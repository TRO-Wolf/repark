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

use std::collections::HashMap;

use arrow_array::{Array, Int64Array, StringArray};
use futures::StreamExt;
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::delete_vector::DeleteVector;

use crate::scan::ArrowRecordBatchStream;

pub(crate) fn checked_delete_position(
    delete_file_path: &str,
    data_file_path: &str,
    pos: i64,
) -> Result<u64> {
    u64::try_from(pos).map_err(|_| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid position delete file '{delete_file_path}': negative position \
                 {pos} for data file '{data_file_path}'"
            ),
        )
    })
}

pub(crate) async fn parse_positional_deletes_record_batch_stream(
    delete_file_path: &str,
    mut stream: ArrowRecordBatchStream,
) -> Result<HashMap<String, DeleteVector>> {
    let mut result: HashMap<String, DeleteVector> = HashMap::default();

    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let columns = batch.columns();

        let [file_paths, positions, ..] = columns else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid position delete file '{delete_file_path}': expected at least 2 \
                     columns (file_path, pos), found {}",
                    columns.len()
                ),
            ));
        };

        let Some(file_paths) = file_paths.as_any().downcast_ref::<StringArray>() else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Could not downcast file paths array to StringArray",
            ));
        };
        let Some(positions) = positions.as_any().downcast_ref::<Int64Array>() else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Could not downcast positions array to Int64Array",
            ));
        };

        let mut current: Option<(&str, Vec<u64>)> = None;
        for (file_path, pos) in file_paths.iter().zip(positions.iter()) {
            let Some(file_path) = file_path else {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Invalid position delete file '{delete_file_path}': null file_path \
                         value (the file_path column is required)"
                    ),
                ));
            };
            let Some(pos) = pos else {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Invalid position delete file '{delete_file_path}': null position \
                         value for data file '{file_path}' (the pos column is required)"
                    ),
                ));
            };

            let position = checked_delete_position(delete_file_path, file_path, pos)?;
            match &mut current {
                Some((path, run)) if *path == file_path => run.push(position),
                _ => {
                    if let Some((path, run)) = current.take() {
                        add_run(&mut result, path, run)?;
                    }
                    current = Some((file_path, vec![position]));
                }
            }
        }
        if let Some((path, run)) = current.take() {
            add_run(&mut result, path, run)?;
        }
    }

    Ok(result)
}

fn add_run(
    result: &mut HashMap<String, DeleteVector>,
    data_file_path: &str,
    mut run: Vec<u64>,
) -> Result<()> {
    run.sort_unstable();
    run.dedup();
    let mut vector = DeleteVector::default();
    vector.insert_positions(&run)?;
    match result.get_mut(data_file_path) {
        Some(existing) => *existing |= vector,
        None => {
            result.insert(data_file_path.to_string(), vector);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn deletes(rows: &[(&str, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ]));
        let paths = StringArray::from(rows.iter().map(|row| row.0).collect::<Vec<_>>());
        let positions = Int64Array::from(rows.iter().map(|row| row.1).collect::<Vec<_>>());
        RecordBatch::try_new(schema, vec![Arc::new(paths), Arc::new(positions)]).expect("batch")
    }

    async fn parsed(batches: Vec<RecordBatch>) -> Result<HashMap<String, Vec<u64>>> {
        let stream: ArrowRecordBatchStream =
            Box::pin(futures::stream::iter(batches.into_iter().map(Ok)));
        let vectors =
            parse_positional_deletes_record_batch_stream("pos-dels.parquet", stream).await?;
        Ok(vectors
            .into_iter()
            .map(|(path, vector)| (path, vector.iter().collect()))
            .collect())
    }

    #[tokio::test]
    async fn positions_out_of_order_repeated_or_split_across_batches_are_all_kept() {
        let found = parsed(vec![
            deletes(&[("a", 5), ("a", 3), ("b", 1), ("a", 5), ("a", 0)]),
            deletes(&[("a", 9), ("b", 0), ("b", 1), ("c", 4)]),
        ])
        .await
        .expect("parse");
        assert_eq!(found.len(), 3);
        assert_eq!(found["a"], vec![0, 3, 5, 9]);
        assert_eq!(found["b"], vec![0, 1]);
        assert_eq!(found["c"], vec![4]);
    }

    #[tokio::test]
    async fn a_negative_position_is_refused_by_name() {
        let error = parsed(vec![deletes(&[("a", 2), ("a", -1)])])
            .await
            .expect_err("a negative position must be refused");
        assert!(
            error.to_string().contains("negative position -1"),
            "{error}"
        );
    }
}
