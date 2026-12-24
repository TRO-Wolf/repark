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
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use repark_iceberg_format::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS};
use repark_iceberg_format::spec::{Struct, TableProperties};

use super::{DmlError, decode_file_path, decode_position};
use crate::writer::base_writer::position_delete_writer::PositionDeleteWriterConfig;

/// Sorts position-delete pairs into the ascending order the Iceberg spec requires. The concurrent
/// scan interleaves files, so the pairs arrive unordered. A named seam, so a test can pin it.
pub fn sort_position_delete_pairs(pairs: &mut [(String, i64)]) {
    pairs.sort();
}

pub fn position_delete_unpartitioned_fast_path(
    spec_count: usize,
    default_field_count: usize,
) -> bool {
    spec_count == 1 && default_field_count == 0
}

pub fn split_pairs_by_file(pairs: &[(String, i64)]) -> Vec<Vec<(String, i64)>> {
    let mut sorted = pairs.to_vec();
    sort_position_delete_pairs(&mut sorted);
    let mut runs: Vec<Vec<(String, i64)>> = Vec::new();
    for pair in sorted {
        if let Some(run) = runs.last_mut()
            && run[0].0 == pair.0
        {
            run.push(pair);
            continue;
        }
        runs.push(vec![pair]);
    }
    runs
}

/// The `(path, pos)` pairs of one position-delete output file, keyed by the `(spec_id, partition)`
/// of the data files they delete from.
pub type PositionDeleteGroups = HashMap<(i32, Struct), Vec<(String, i64)>>;

/// Groups `(path, pos)` pairs by the `(spec_id, partition)` of the data file each deletes from, so
/// every output file is stamped like its target. Only the partitioned path reaches this. A pair
/// whose data file is absent from `path_to_partition` is a hard error: the pairs come from a scan of
/// the same snapshot that built the map. The old fallback fabricated an EMPTY tuple under a
/// PARTITIONED spec, writing a delete file under a `field=null` path that no reader can match.
pub fn group_pairs_by_partition(
    pairs: &[(String, i64)],
    path_to_partition: &HashMap<String, (i32, Struct)>,
) -> Result<PositionDeleteGroups, DmlError> {
    let mut groups = PositionDeleteGroups::new();
    for pair in pairs {
        let key = path_to_partition.get(&pair.0).cloned().ok_or_else(|| {
            DmlError::Invariant(format!(
                "position-delete: data file `{}` is not a live file of the current snapshot, so \
                 its partition cannot be resolved",
                pair.0
            ))
        })?;
        groups.entry(key).or_default().push(pair.clone());
    }
    Ok(groups)
}

pub const POSITION_DELETE_BATCH_BYTE_BOUND: usize = 256 * 1024 * 1024;

pub fn position_delete_batch_rows(properties: &HashMap<String, String>) -> Result<usize, DmlError> {
    match properties.get(TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS) {
        None => Ok(TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS_DEFAULT),
        Some(value) => match value.parse::<usize>() {
            Ok(rows) if rows > 0 => Ok(rows),
            _ => Err(DmlError::InvalidProperty(format!(
                "Invalid value '{value}' for table property '{}'",
                TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS
            ))),
        },
    }
}

pub fn chunk_position_delete_pairs(
    pairs: &[(String, i64)],
    row_bound: usize,
    byte_bound: usize,
) -> Vec<Range<usize>> {
    let mut chunks = Vec::new();
    let mut start = 0;
    while start < pairs.len() {
        let mut rows: usize = 0;
        let mut bytes: usize = 0;
        let mut end = start;
        while end < pairs.len() {
            if rows > 0
                && (rows >= row_bound || bytes.saturating_add(pairs[end].0.len()) > byte_bound)
            {
                break;
            }
            bytes = bytes.saturating_add(pairs[end].0.len());
            rows += 1;
            end += 1;
        }
        chunks.push(start..end);
        start = end;
    }
    chunks
}

pub fn position_delete_chunk_batch(
    config: &PositionDeleteWriterConfig,
    chunk: &[(String, i64)],
) -> Result<RecordBatch, DmlError> {
    let mut bytes: usize = 0;
    for (path, _) in chunk {
        bytes = bytes.saturating_add(path.len());
    }
    let within_limit = i64::try_from(bytes).is_ok_and(|count| count <= i64::from(i32::MAX));
    if !within_limit {
        return Err(DmlError::Invariant(format!(
            "position-delete batch of {} rows holds {bytes} path bytes, past the Utf8 StringArray limit",
            chunk.len()
        )));
    }
    let paths: Vec<&str> = chunk.iter().map(|(path, _)| path.as_str()).collect();
    let positions: Vec<i64> = chunk.iter().map(|(_, pos)| *pos).collect();
    RecordBatch::try_new(config.arrow_schema().clone(), vec![
        Arc::new(StringArray::from(paths)) as ArrayRef,
        Arc::new(Int64Array::from(positions)) as ArrayRef,
    ])
    .map_err(|e| DmlError::Arrow(e, Some("Failed to build position-delete batch".into())))
}

pub fn push_deleted_pairs(
    batch: &RecordBatch,
    keep_mask: Option<&BooleanArray>,
    pairs: &mut Vec<(String, i64)>,
) -> Result<(), DmlError> {
    let file_col = batch
        .column_by_name(RESERVED_COL_NAME_FILE)
        .ok_or_else(|| DmlError::Invariant("delete scan missing _file column".to_string()))?;
    let pos_col = batch
        .column_by_name(RESERVED_COL_NAME_POS)
        .ok_or_else(|| DmlError::Invariant("delete scan missing _pos column".to_string()))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DmlError::Invariant("_pos column is not Int64".to_string()))?;

    for row in 0..batch.num_rows() {
        // A NULL predicate result does NOT match, per SQL three-valued logic.
        let delete_row = match keep_mask {
            None => true,
            Some(mask) => mask.is_valid(row) && mask.value(row),
        };
        if delete_row {
            pairs.push((
                decode_file_path(file_col, row)?,
                decode_position(pos_col, row)?,
            ));
        }
    }
    Ok(())
}

pub fn push_updated_pairs(
    batch: &RecordBatch,
    mask: &BooleanArray,
    pairs: &mut Vec<(String, i64)>,
) -> Result<(), DmlError> {
    let file_col = batch
        .column_by_name(RESERVED_COL_NAME_FILE)
        .ok_or_else(|| DmlError::Invariant("update scan missing _file column".to_string()))?;
    let pos_col = batch
        .column_by_name(RESERVED_COL_NAME_POS)
        .ok_or_else(|| DmlError::Invariant("update scan missing _pos column".to_string()))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DmlError::Invariant("_pos column is not Int64".to_string()))?;
    for row in 0..mask.len() {
        if mask.value(row) {
            pairs.push((
                decode_file_path(file_col, row)?,
                decode_position(pos_col, row)?,
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "position_pairs_tests.rs"]
mod tests;
