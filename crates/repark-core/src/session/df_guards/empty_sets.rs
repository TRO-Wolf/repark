use std::cell::RefCell;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, Result, ScalarValue};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, Expr, GroupingSet, LogicalPlan, LogicalPlanBuilder, Operator, lit,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::constant_keys::{aggregate_offset, counts_rows, row_count};

#[derive(Debug)]
pub(super) struct DropEmptyInputSets;

impl OptimizerRule for DropEmptyInputSets {
    fn name(&self) -> &str {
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
        let guarded_inputs = RefCell::new(Vec::new());
        plan.transform_down_up_with_subqueries(
            |node| {
                let mut stack = guarded_inputs.borrow_mut();
                let guarded = stack.last().copied().unwrap_or(false);
                stack.push(guards_input(&node) || (guarded && passes_columns(&node)));
                Ok(Transformed::no(node))
            },
            |node| {
                let guarded = {
                    let mut stack = guarded_inputs.borrow_mut();
                    stack.pop();
                    stack.last().copied().unwrap_or(false)
                };
                if guarded {
                    Ok(Transformed::no(node))
                } else {
                    guard(node, config)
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
    let columns: Vec<Expr> = aggregate
        .schema
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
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
    let LogicalPlan::Projection(projection) = node else {
        return false;
    };
    matches!(projection.input.as_ref(), LogicalPlan::Aggregate(_))
        && projection
            .expr
            .iter()
            .all(|expr| matches!(expr, Expr::Column(_)))
}

fn guards_input(node: &LogicalPlan) -> bool {
    let LogicalPlan::Filter(filter) = node else {
        return false;
    };
    let input = match filter.input.as_ref() {
        LogicalPlan::Projection(projection) if passes_columns(filter.input.as_ref()) => {
            projection.input.as_ref()
        }
        input => input,
    };
    let LogicalPlan::Aggregate(aggregate) = input else {
        return false;
    };
    split_conjunction(&filter.predicate)
        .into_iter()
        .any(|conjunct| guards(conjunct, aggregate))
}

fn guards(conjunct: &Expr, aggregate: &Aggregate) -> bool {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Gt,
        right,
    }) = conjunct
    else {
        return false;
    };
    let (Expr::Column(column), Expr::Literal(ScalarValue::Int64(Some(0)), _)) =
        (left.as_ref(), right.as_ref())
    else {
        return false;
    };
    let offset = aggregate_offset(aggregate);
    aggregate.aggr_expr.iter().enumerate().any(|(index, expr)| {
        counts_rows(expr)
            && Column::from(aggregate.schema.qualified_field(offset + index)) == *column
    })
}

#[cfg(test)]
mod tests;
