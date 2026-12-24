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
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use repark_iceberg_format::spec::{
    DataFile, PartitionSpecRef, SchemaRef, StructType, deserialize_data_file_from_json,
};

use super::DmlError;
use crate::writer::partitioning::fanout_writer::ascending_partition_order;

pub const DATA_FILES_COL_NAME: &str = "data_files";
pub const WRITE_PARTITION_INDEX_COL_NAME: &str = "write_partition_index";

// Create a record batch with serialized data files
pub fn written_files_batch(
    data_files: Vec<String>,
    partition: u64,
) -> Result<RecordBatch, DmlError> {
    let len = data_files.len();
    let files_array = Arc::new(StringArray::from(data_files)) as ArrayRef;
    let index_array = Arc::new(UInt64Array::from_value(partition, len)) as ArrayRef;

    RecordBatch::try_new(written_files_schema(), vec![files_array, index_array])
        .map_err(|e| DmlError::Arrow(e, Some("Failed to make result batch".to_string())))
}

pub fn written_files_schema() -> ArrowSchemaRef {
    // Define a schema.
    Arc::new(ArrowSchema::new(vec![
        Field::new(DATA_FILES_COL_NAME, DataType::Utf8, false),
        Field::new(WRITE_PARTITION_INDEX_COL_NAME, DataType::UInt64, false),
    ]))
}

pub struct WrittenFiles {
    spec_id: i32,
    partition_type: StructType,
    current_schema: SchemaRef,
    data_files: Vec<(u64, DataFile)>,
    total_record_count: u64,
}

impl WrittenFiles {
    pub fn try_new(
        output_spec: &PartitionSpecRef,
        current_schema: SchemaRef,
    ) -> repark_iceberg_error::Result<Self> {
        let spec_id = output_spec.spec_id();
        let partition_type = output_spec.partition_type(&current_schema)?;
        Ok(Self {
            spec_id,
            partition_type,
            current_schema,
            data_files: Vec::new(),
            total_record_count: 0,
        })
    }

    pub fn add_batch(&mut self, batch: &RecordBatch) -> Result<(), DmlError> {
        let files_array = batch
            .column_by_name(DATA_FILES_COL_NAME)
            .ok_or_else(|| {
                DmlError::Invariant("Expected 'data_files' column in input batch".to_string())
            })?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DmlError::Invariant("Expected 'data_files' column to be StringArray".to_string())
            })?;

        let index_array = batch
            .column_by_name(WRITE_PARTITION_INDEX_COL_NAME)
            .ok_or_else(|| {
                DmlError::Invariant(
                    "Expected 'write_partition_index' column in input batch".to_string(),
                )
            })?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                DmlError::Invariant(
                    "Expected 'write_partition_index' column to be UInt64Array".to_string(),
                )
            })?;

        // Deserialize all data files from the StringArray
        let batch_files: Vec<(u64, DataFile)> = files_array
            .iter()
            .zip(index_array.iter())
            .filter_map(|(file, index)| file.map(|file| (file, index)))
            .map(|(file, index)| -> Result<(u64, DataFile), DmlError> {
                let index = index.ok_or_else(|| {
                    DmlError::Invariant(
                        "Expected non-null 'write_partition_index' value".to_string(),
                    )
                })?;
                // Parse JSON to DataFileSerde and convert to DataFile
                deserialize_data_file_from_json(
                    file,
                    self.spec_id,
                    &self.partition_type,
                    &self.current_schema,
                )
                .map_err(DmlError::Iceberg)
                .map(|data_file| (index, data_file))
            })
            .collect::<Result<_, DmlError>>()?;

        // add record_counts from the current batch to total record count
        self.total_record_count += batch_files.iter().map(|f| f.1.record_count()).sum::<u64>();

        // Add all deserialized files to our collection
        self.data_files.extend(batch_files);
        Ok(())
    }

    pub fn record_count(&self) -> u64 {
        self.total_record_count
    }

    pub fn into_commit_order(self) -> Vec<DataFile> {
        let mut data_files = self.data_files;
        data_files.sort_by(|left, right| {
            ascending_partition_order(left.1.partition(), right.1.partition())
                .then_with(|| left.0.cmp(&right.0))
        });
        data_files
            .into_iter()
            .map(|(_, data_file)| data_file)
            .collect()
    }
}

pub fn reordered_data_files(
    files: Vec<DataFile>,
    order: impl FnOnce(Vec<DataFile>) -> Vec<DataFile>,
) -> Result<Vec<DataFile>, DmlError> {
    let mut expected: HashMap<String, usize> = HashMap::new();
    for file in &files {
        *expected.entry(file.file_path().to_string()).or_insert(0) += 1;
    }
    let reordered = order(files);
    if reordered.len() != expected.values().sum::<usize>() {
        return Err(DmlError::Invariant(
            "data file commit order hook must return a permutation of its input files".to_string(),
        ));
    }
    for file in &reordered {
        match expected.get_mut(file.file_path()) {
            Some(count) if *count > 0 => *count -= 1,
            _ => {
                return Err(DmlError::Invariant(
                    "data file commit order hook must return a permutation of its input files"
                        .to_string(),
                ));
            }
        }
    }
    Ok(reordered)
}
