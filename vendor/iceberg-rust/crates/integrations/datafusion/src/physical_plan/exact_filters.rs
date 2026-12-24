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

use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::execution_props::ExecutionProps;
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};

pub(crate) fn physical_exact_filters(
    filters: &[Expr],
    schema: &ArrowSchemaRef,
) -> (Vec<Expr>, Vec<Arc<dyn PhysicalExpr>>) {
    let Ok(output) = DFSchema::try_from(schema.as_ref().clone()) else {
        return (Vec::new(), Vec::new());
    };
    let props = ExecutionProps::new();
    filters
        .iter()
        .filter_map(|filter| {
            let unqualified = filter
                .clone()
                .transform(|node| match node {
                    Expr::Column(column) if column.relation.is_some() => Ok(Transformed::yes(
                        Expr::Column(Column::new_unqualified(column.name)),
                    )),
                    other => Ok(Transformed::no(other)),
                })
                .ok()?
                .data;
            let physical = create_physical_expr(&unqualified, &output, &props).ok()?;
            Some((unqualified, physical))
        })
        .unzip()
}

pub(crate) fn answer_pushed_filters(
    exact: &[Arc<dyn PhysicalExpr>],
    phase: FilterPushdownPhase,
    child_pushdown_result: ChildPushdownResult,
) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
    if phase != FilterPushdownPhase::Pre {
        return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
    }
    let answers = child_pushdown_result
        .parent_filters
        .iter()
        .map(|pushed| {
            if exact
                .iter()
                .any(|applied| applied.as_ref() == pushed.filter.as_ref())
            {
                PushedDown::Yes
            } else {
                PushedDown::No
            }
        })
        .collect();
    Ok(FilterPushdownPropagation::with_parent_pushdown_result(
        answers,
    ))
}
