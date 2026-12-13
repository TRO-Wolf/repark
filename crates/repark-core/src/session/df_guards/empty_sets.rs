use std::cell::RefCell;

use datafusion::common::Result;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Aggregate, Expr, GroupingSet, LogicalPlan, LogicalPlanBuilder, lit,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::constant_keys::{counts_rows, row_count};

#[derive(Debug)]
pub(super) struct DropEmptyInputSets;

impl OptimizerRule for DropEmptyInputSets {
    fn name(&self) -> &'static str {
        "repark_drop_empty_input_sets"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let guarded = RefCell::new(Vec::new());
        plan.transform_down_up_with_subqueries(
            |node| {
                let mut stack = guarded.borrow_mut();
                let parent = stack.last() == Some(&true);
                stack.push(guards_input(&node) || (parent && passes_columns(&node)));
                Ok(Transformed::no(node))
            },
            |node| {
                let mut stack = guarded.borrow_mut();
                stack.pop();
                match stack.last() {
                    Some(true) => Ok(Transformed::no(node)),
                    _ => guard(node, config),
                }
            },
        )
    }
}

fn guard(plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Aggregate(aggregate) = &plan else {
        return Ok(Transformed::no(plan));
    };
    if !holds_empty_set(aggregate) {
        return Ok(Transformed::no(plan));
    }
    let columns = aggregate.schema.columns().into_iter().map(Expr::Column);
    let (aggregate, rows) = row_count(aggregate, config)?;
    LogicalPlanBuilder::from(LogicalPlan::Aggregate(aggregate))
        .filter(rows.gt(lit(0_i64)))?
        .project(columns)?
        .build()
        .map(Transformed::yes)
}

fn holds_empty_set(aggregate: &Aggregate) -> bool {
    match aggregate.group_expr.as_slice() {
        [Expr::GroupingSet(GroupingSet::Rollup(_) | GroupingSet::Cube(_))] => true,
        [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => sets.iter().any(Vec::is_empty),
        _ => false,
    }
}

fn passes_columns(node: &LogicalPlan) -> bool {
    matches!(node, LogicalPlan::Projection(projection)
        if matches!(projection.input.as_ref(), LogicalPlan::Aggregate(_))
            && projection.expr.iter().all(|expr| matches!(expr, Expr::Column(_))))
}

fn guards_input(node: &LogicalPlan) -> bool {
    let LogicalPlan::Filter(filter) = node else {
        return false;
    };
    let input = match filter.input.as_ref() {
        LogicalPlan::Projection(projection) if passes_columns(&filter.input) => &projection.input,
        _ => &filter.input,
    };
    let LogicalPlan::Aggregate(aggregate) = input.as_ref() else {
        return false;
    };
    let Ok(groups) = aggregate.group_expr_len() else {
        return false;
    };
    split_conjunction(&filter.predicate)
        .into_iter()
        .any(|conjunct| {
            aggregate.aggr_expr.iter().enumerate().any(|(index, expr)| {
                let rows = Expr::from(aggregate.schema.qualified_field(groups + index));
                counts_rows(expr) && rows.gt(lit(0_i64)) == *conjunct
            })
        })
}

#[cfg(test)]
mod tests;
