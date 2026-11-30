use std::sync::Arc;

use datafusion::common::{Result, tree_node::Transformed};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, LogicalPlanBuilder, ident, lit};
use datafusion::logical_expr::{expr::AggregateFunction, utils::COUNT_STAR_EXPANSION};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

#[derive(Debug)]
pub(super) struct KeepConstantKeys {
    pub(super) inner: Arc<dyn OptimizerRule + Send + Sync>,
}

impl OptimizerRule for KeepConstantKeys {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.inner.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let original = matches!(plan, LogicalPlan::Aggregate(_)).then(|| plan.clone());
        let rewritten = self.inner.rewrite(plan, config)?;
        if let Some(original) = original
            && let LogicalPlan::Projection(projection) = &rewritten.data
            && let LogicalPlan::Aggregate(aggregate) = projection.input.as_ref()
            && aggregate.group_expr.is_empty()
        {
            if config.options().optimizer.max_passes < 2 {
                return Ok(Transformed::no(original));
            }
            let (aggregate, rows) = row_count(aggregate, config)?;
            return LogicalPlanBuilder::from(LogicalPlan::Aggregate(aggregate))
                .filter(rows.gt(lit(0_i64)))?
                .project(projection.expr.clone())?
                .build()
                .map(Transformed::yes);
        }
        Ok(rewritten)
    }
}

pub(super) fn row_count(
    aggregate: &Aggregate,
    config: &dyn OptimizerConfig,
) -> Result<(Aggregate, Expr)> {
    if let Some(index) = aggregate.aggr_expr.iter().position(counts_rows) {
        let rows = Expr::from(
            aggregate
                .schema
                .qualified_field(aggregate_offset(aggregate) + index),
        );
        return Ok((aggregate.clone(), rows));
    }
    let mut name = config.alias_generator().next("__repark_group_rows");
    while aggregate.schema.has_column_with_unqualified_name(&name) {
        name = config.alias_generator().next("__repark_group_rows");
    }
    let mut aggr_expr = aggregate.aggr_expr.clone();
    aggr_expr.push(count(lit(COUNT_STAR_EXPANSION)).alias(&name));
    let added = Aggregate::try_new(
        Arc::clone(&aggregate.input),
        aggregate.group_expr.clone(),
        aggr_expr,
    )?;
    Ok((added, ident(name)))
}

pub(super) fn aggregate_offset(aggregate: &Aggregate) -> usize {
    aggregate
        .schema
        .fields()
        .len()
        .saturating_sub(aggregate.aggr_expr.len())
}

pub(super) fn counts_rows(expr: &Expr) -> bool {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = expr.clone().unalias() else {
        return false;
    };
    let literal = matches!(params.args.as_slice(), [Expr::Literal(value, _)] if !value.is_null());
    let plain = !params.distinct && params.filter.is_none() && params.order_by.is_empty();
    literal && plain && func.name() == "count"
}
