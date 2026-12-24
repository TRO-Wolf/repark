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

use datafusion::arrow::datatypes::{Field, Fields, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
#[cfg(test)]
pub(super) use iceberg::dml::MAX_WRITE_COMPATIBILITY_DEPTH;
pub(super) use iceberg::dml::field_is_write_compatible;
use iceberg::dml::leaf_layout_compatible;

pub(super) fn canonical_layout_input(
    input: Arc<dyn ExecutionPlan>,
    expected_fields: &Fields,
) -> DFResult<(Arc<dyn ExecutionPlan>, SchemaRef)> {
    let input_schema = input.schema();
    let needs_cast = |input_field: &Arc<Field>, expected_field: &Arc<Field>| {
        input_field.data_type() != expected_field.data_type()
            && leaf_layout_compatible(input_field.data_type(), expected_field.data_type())
    };
    if !input_schema
        .fields()
        .iter()
        .zip(expected_fields.iter())
        .any(|(input, expected)| needs_cast(input, expected))
    {
        return Ok((input, input_schema));
    }
    let canonical_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = input_schema
        .fields()
        .iter()
        .zip(expected_fields.iter())
        .enumerate()
        .map(|(index, (input_field, expected_field))| {
            let expr: Arc<dyn PhysicalExpr> = if needs_cast(input_field, expected_field) {
                Arc::new(CastExpr::new(
                    Arc::new(Column::new(input_field.name(), index)),
                    expected_field.data_type().clone(),
                    None,
                ))
            } else {
                Arc::new(Column::new(input_field.name(), index))
            };
            (expr, input_field.name().clone())
        })
        .collect();
    let input = Arc::new(ProjectionExec::try_new(canonical_exprs, input)?);
    let input_schema = input.schema();
    Ok((input, input_schema))
}
