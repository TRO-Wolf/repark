use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::{Cast, DmlStatement, Expr, LogicalPlan, Projection};
use repark_functions::java_double::refit_float_kernel;

pub(super) fn planned_stores(plan: &LogicalPlan) -> Result<Vec<Vec<DataType>>> {
    let mut stores = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Dml(dml) = node {
            stores.push(field_types(dml.input.schema()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(stores)
}

pub(super) fn restore_stores(plan: LogicalPlan, stores: &[Vec<DataType>]) -> Result<LogicalPlan> {
    if stores.is_empty() {
        return Ok(plan);
    }
    let mut planned = stores.iter();
    plan.transform_down_with_subqueries(|node| match node {
        LogicalPlan::Dml(dml) => match planned.next() {
            Some(types) => restore(dml, types),
            None => Ok(Transformed::no(LogicalPlan::Dml(dml))),
        },
        other => Ok(Transformed::no(other)),
    })
    .data()
}

fn field_types(schema: &DFSchema) -> Vec<DataType> {
    schema
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect()
}

fn restore(mut dml: DmlStatement, planned: &[DataType]) -> Result<Transformed<LogicalPlan>> {
    let schema = Arc::clone(dml.input.schema());
    let found = field_types(&schema);
    if found.len() != planned.len() || found == planned {
        return Ok(Transformed::no(LogicalPlan::Dml(dml)));
    }
    let (exprs, input) = match dml.input.as_ref() {
        LogicalPlan::Projection(projection) => {
            (projection.expr.clone(), Arc::clone(&projection.input))
        }
        _ => (
            schema.columns().into_iter().map(Expr::Column).collect(),
            Arc::clone(&dml.input),
        ),
    };
    let exprs = exprs
        .into_iter()
        .zip(schema.iter())
        .zip(found.iter().zip(planned))
        .map(|((expr, (qualifier, field)), (found, planned))| {
            if found == planned {
                return Ok(expr);
            }
            let value = match expr {
                Expr::Alias(alias) => *alias.expr,
                other => other,
            };
            let stored = Expr::Cast(Cast::new(Box::new(value), planned.clone()));
            Ok(refit_float_kernel(stored, input.schema())?
                .data
                .alias_qualified(qualifier.cloned(), field.name()))
        })
        .collect::<Result<Vec<_>>>()?;
    dml.input = Arc::new(LogicalPlan::Projection(Projection::try_new(exprs, input)?));
    Ok(Transformed::yes(LogicalPlan::Dml(dml)))
}

#[cfg(test)]
mod tests;
