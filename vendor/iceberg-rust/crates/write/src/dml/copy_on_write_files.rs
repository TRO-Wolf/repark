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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{ArrowError, DataType, Field, Schema as ArrowSchema, SchemaRef};
use repark_iceberg_format::metadata_columns::RESERVED_COL_NAME_FILE;
use repark_iceberg_format::spec::DataFile;

use super::{DmlError, decode_file_paths_batch};

pub fn matched_rows_per_file(
    batch: &RecordBatch,
    mask: &BooleanArray,
) -> Result<HashMap<String, u64>, DmlError> {
    let mut matched: HashMap<String, u64> = HashMap::new();
    if mask.true_count() == 0 {
        return Ok(matched);
    }
    let file_col = batch
        .column_by_name(RESERVED_COL_NAME_FILE)
        .ok_or_else(|| {
            DmlError::Invariant("copy-on-write scan missing _file column".to_string())
        })?;
    for (row, path) in decode_file_paths_batch(file_col)?.into_iter().enumerate() {
        if mask.value(row) {
            match matched.get_mut(path) {
                Some(rows) => *rows += 1,
                None => {
                    matched.insert(path.to_string(), 1);
                }
            }
        }
    }
    Ok(matched)
}

pub fn matched_files_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("file", DataType::Utf8, false),
        Field::new("matched", DataType::UInt64, false),
    ]))
}

pub fn matched_files_batch(
    schema: &SchemaRef,
    matched: HashMap<String, u64>,
) -> Result<RecordBatch, ArrowError> {
    let (files, rows): (Vec<_>, Vec<_>) = matched.into_iter().unzip();
    RecordBatch::try_new(Arc::clone(schema), vec![
        Arc::new(StringArray::from(files)),
        Arc::new(UInt64Array::from(rows)),
    ])
}

#[derive(Debug, Default)]
pub struct MatchedFiles {
    pub rows: u64,
    pub files: HashSet<String>,
}

impl MatchedFiles {
    pub fn add_batch(&mut self, batch: &RecordBatch) -> Result<(), DmlError> {
        let files = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| unexpected_column("file"))?;
        let rows = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| unexpected_column("matched"))?;
        for (file, rows) in files.iter().flatten().zip(rows.values()) {
            self.rows += rows;
            if !self.files.contains(file) {
                self.files.insert(file.to_string());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct RewrittenFiles(Mutex<BTreeMap<usize, Vec<DataFile>>>);

impl RewrittenFiles {
    pub fn add(&self, index: usize, files: Vec<DataFile>) -> Result<(), DmlError> {
        self.0
            .lock()
            .map_err(|_| poisoned_collector())?
            .insert(index, files);
        Ok(())
    }

    pub fn take(&self) -> Result<Vec<DataFile>, DmlError> {
        let written = std::mem::take(&mut *self.0.lock().map_err(|_| poisoned_collector())?);
        Ok(written.into_values().flatten().collect())
    }
}

fn unexpected_column(name: &str) -> DmlError {
    DmlError::Invariant(format!(
        "copy-on-write result column `{name}` has another type"
    ))
}

fn poisoned_collector() -> DmlError {
    DmlError::Aborted("the copy-on-write file collector lock was poisoned".into())
}

#[cfg(test)]
#[path = "copy_on_write_files_tests.rs"]
mod tests;
