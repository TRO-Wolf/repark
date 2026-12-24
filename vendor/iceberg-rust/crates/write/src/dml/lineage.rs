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

use arrow_array::builder::Int64Builder;
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use arrow_select::filter::filter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use repark_iceberg_format::metadata_columns::{
    RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_ROW_ID,
    RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_FIELD_ID_ROW_ID,
    format_supports_row_lineage,
};
use repark_iceberg_format::spec::FormatVersion;

use super::DmlError;

pub fn push_lineage_scan_columns(projection: &mut Vec<String>, version: FormatVersion) {
    if format_supports_row_lineage(version) {
        projection.push(RESERVED_COL_NAME_ROW_ID.to_string());
        projection.push(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER.to_string());
    }
}

pub fn filter_lineage_columns(
    batch: &RecordBatch,
    mask: &BooleanArray,
) -> Result<Option<(ArrayRef, ArrayRef)>, DmlError> {
    let Some(row_id) = batch.column_by_name(RESERVED_COL_NAME_ROW_ID) else {
        return Ok(None);
    };
    let seq = batch
        .column_by_name(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
        .ok_or_else(|| {
            DmlError::Invariant(
                "scan projected _row_id without _last_updated_sequence_number".to_string(),
            )
        })?;
    let row_id = filter(row_id, mask).map_err(|e| DmlError::Arrow(e, None))?;
    let seq = filter(seq, mask).map_err(|e| DmlError::Arrow(e, None))?;
    Ok(Some((row_id, seq)))
}

pub fn null_last_updated_where_true(
    last_updated: ArrayRef,
    mask: &BooleanArray,
) -> Result<ArrayRef, DmlError> {
    let longs = last_updated
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            DmlError::Invariant("_last_updated_sequence_number is not Int64".to_string())
        })?;
    let mut builder = Int64Builder::with_capacity(longs.len());
    for index in 0..longs.len() {
        if mask.value(index) {
            builder.append_null();
        } else if longs.is_valid(index) {
            builder.append_value(longs.value(index));
        } else {
            builder.append_null();
        }
    }
    Ok(Arc::new(builder.finish()))
}

pub fn table_prefix_batch(
    batch: &RecordBatch,
    table_field_count: usize,
) -> Result<RecordBatch, DmlError> {
    if batch.num_columns() < table_field_count {
        return Err(DmlError::Invariant(format!(
            "write batch has {} columns, expected at least {table_field_count} table columns",
            batch.num_columns()
        )));
    }
    let fields: Vec<Arc<Field>> = batch
        .schema()
        .fields()
        .iter()
        .take(table_field_count)
        .cloned()
        .collect();
    let columns: Vec<ArrayRef> = batch.columns()[..table_field_count].to_vec();
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)
        .map_err(|e| DmlError::Arrow(e, None))
}

pub fn attach_update_lineage(
    scan_batch: &RecordBatch,
    keep: &BooleanArray,
    rewritten: RecordBatch,
    null_last_updated_where: Option<&BooleanArray>,
) -> Result<RecordBatch, DmlError> {
    let Some((row_id, last_updated)) = filter_lineage_columns(scan_batch, keep)? else {
        return Ok(rewritten);
    };
    let last_updated = match null_last_updated_where {
        Some(mask) => null_last_updated_where_true(last_updated, mask)?,
        None => {
            let all_updated = BooleanArray::from(vec![true; last_updated.len()]);
            null_last_updated_where_true(last_updated, &all_updated)?
        }
    };
    attach_lineage(rewritten, row_id, last_updated)
}

pub fn attach_lineage(
    table_batch: RecordBatch,
    row_id: ArrayRef,
    last_updated: ArrayRef,
) -> Result<RecordBatch, DmlError> {
    let mut fields: Vec<Arc<Field>> = table_batch.schema().fields().iter().cloned().collect();
    let mut columns = table_batch.columns().to_vec();
    fields.push(Arc::new(lineage_arrow_field(
        RESERVED_COL_NAME_ROW_ID,
        RESERVED_FIELD_ID_ROW_ID,
    )));
    fields.push(Arc::new(lineage_arrow_field(
        RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
        RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER,
    )));
    columns.push(row_id);
    columns.push(last_updated);
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)
        .map_err(|e| DmlError::Arrow(e, None))
}

fn lineage_arrow_field(name: &'static str, field_id: i32) -> Field {
    Field::new(name, DataType::Int64, true).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        field_id.to_string(),
    )]))
}
