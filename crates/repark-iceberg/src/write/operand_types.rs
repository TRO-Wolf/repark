use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Fields};
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;

pub const OPERAND_RULE: &str = "spark_decimal_float_widen";

#[must_use]
pub fn retyped_outputs(ctx: &SessionContext, plan: &LogicalPlan) -> Vec<Option<DataType>> {
    let before = plan.schema().fields();
    let unchanged = vec![None; before.len()];
    let state = ctx.state();
    let Some(rule) = state
        .analyzer()
        .rules
        .iter()
        .find(|rule| rule.name() == OPERAND_RULE)
    else {
        return unchanged;
    };
    let Ok(retyped) = rule.analyze(plan.clone(), state.config_options()) else {
        return unchanged;
    };
    let after = retyped.schema().fields();
    if after.len() != before.len() {
        return unchanged;
    }
    before
        .iter()
        .zip(after.iter())
        .map(|(before, after)| {
            (before.data_type() != after.data_type()).then(|| after.data_type().clone())
        })
        .collect()
}

#[must_use]
pub fn settled_fields(ctx: &SessionContext, plan: &LogicalPlan) -> Fields {
    plan.schema()
        .fields()
        .iter()
        .zip(retyped_outputs(ctx, plan))
        .map(|(field, retyped)| match retyped {
            Some(data_type) => Arc::new(field.as_ref().clone().with_data_type(data_type)),
            None => Arc::clone(field),
        })
        .collect()
}

#[cfg(test)]
mod tests;
