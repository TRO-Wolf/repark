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

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, Decimal128Array, RecordBatch};
use repark_iceberg_error::{Error, ErrorKind, Result};

const MAX_LONG_DECIMAL_PRECISION: u8 = 18;

pub(crate) fn check_fixed_length_decimals(batch: &RecordBatch) -> Result<()> {
    let mut pending: Vec<(&str, &dyn Array)> = batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| (field.name().as_str(), column.as_ref()))
        .collect();
    while let Some((column, array)) = pending.pop() {
        if let Some(values) = array.as_primitive_opt::<Decimal128Type>() {
            check_values(column, values)?;
        } else if let Some(parent) = array.as_struct_opt() {
            pending.extend(
                parent
                    .columns()
                    .iter()
                    .map(|child| (column, child.as_ref())),
            );
        } else if let Some(list) = array.as_list_opt::<i32>() {
            pending.push((column, list.values().as_ref()));
        } else if let Some(list) = array.as_list_opt::<i64>() {
            pending.push((column, list.values().as_ref()));
        } else if let Some(list) = array.as_fixed_size_list_opt() {
            pending.push((column, list.values().as_ref()));
        } else if let Some(map) = array.as_map_opt() {
            pending.push((column, map.entries()));
        }
    }
    Ok(())
}

fn check_values(column: &str, values: &Decimal128Array) -> Result<()> {
    let precision = values.precision();
    if precision <= MAX_LONG_DECIMAL_PRECISION {
        return Ok(());
    }
    let Some(limit) = 10_i128.checked_pow(u32::from(precision)) else {
        return Ok(());
    };
    let bounds = (1 - limit)..=(limit - 1);
    let too_large = values
        .values()
        .iter()
        .enumerate()
        .find(|(index, value)| !bounds.contains(*value) && values.is_valid(*index));
    match too_large {
        Some((_, value)) => Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Cannot write value as decimal({precision},{}), too large: {} (column {column})",
                values.scale(),
                plain_decimal(*value, values.scale())
            ),
        )),
        None => Ok(()),
    }
}

fn plain_decimal(unscaled: i128, scale: i8) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let scale = usize::try_from(scale).unwrap_or(0);
    let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    match fraction {
        "" => format!("{sign}{whole}"),
        _ => format!("{sign}{whole}.{fraction}"),
    }
}

#[cfg(test)]
mod tests;
