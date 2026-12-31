use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, NullEquality, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{
    BinaryExpr, Distinct, Expr, Filter, Join, JoinConstraint, JoinType, LogicalPlan, Operator,
    Projection, SubqueryAlias,
};

use super::wall_fold::Folds;
use super::{
    Walls, compared, compared_walls, is_ltz_timestamp, made_wall, made_wall_source, naive_micros,
    peeled, read_back_wall, returning_wall,
};

enum Key {
    Pair(Expr, Expr),
    Pushed(bool, LogicalPlan),
}

enum Keyed {
    Kept,
    Pair(Box<(Expr, Expr)>),
    Pushed,
}

pub(super) fn constant_join_keys(
    plan: LogicalPlan,
    folds: &Folds,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Join(join) if join.null_equality != NullEquality::NullEqualsNull => {
            joined(join, folds)
        }
        LogicalPlan::Filter(filter) => filtered(filter, folds),
        other => Ok(Transformed::no(other)),
    }
}

fn joined(join: Join, folds: &Folds) -> Result<Transformed<LogicalPlan>> {
    let mut left = Arc::clone(&join.left);
    let mut right = Arc::clone(&join.right);
    let mut changed = false;
    let mut constraint = join.join_constraint;
    let mut on = Vec::with_capacity(join.on.len());
    for (left_key, right_key) in &join.on {
        let pair = match keyed(
            left_key,
            right_key,
            &mut left,
            &mut right,
            join.join_type,
            folds,
        )? {
            Keyed::Pair(pair) => {
                changed = true;
                *pair
            }
            Keyed::Pushed => {
                changed = true;
                (left_key.clone(), right_key.clone())
            }
            Keyed::Kept => (left_key.clone(), right_key.clone()),
        };
        if pair.0.get_as_join_column().is_none() || pair.1.get_as_join_column().is_none() {
            constraint = JoinConstraint::On;
        }
        on.push(pair);
    }
    changed |= constraint != join.join_constraint;
    let filter = match &join.filter {
        Some(predicate) => {
            let (predicate, rewritten) =
                conjuncts(predicate, &mut left, &mut right, join.join_type, folds)?;
            changed |= rewritten;
            Some(predicate)
        }
        None => None,
    };
    if !changed {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    Ok(Transformed::yes(LogicalPlan::Join(Join::try_new(
        left,
        right,
        on,
        filter,
        join.join_type,
        constraint,
        join.null_equality,
        join.null_aware,
    )?)))
}

fn filtered(filter: Filter, folds: &Folds) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = filter.input.as_ref() else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };
    if join.join_type != JoinType::Inner || join.null_equality == NullEquality::NullEqualsNull {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }
    let mut left = Arc::clone(&join.left);
    let mut right = Arc::clone(&join.right);
    let (predicate, rewritten) = conjuncts(
        &filter.predicate,
        &mut left,
        &mut right,
        join.join_type,
        folds,
    )?;
    if !rewritten {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }
    let join = Join::try_new(
        left,
        right,
        join.on.clone(),
        join.filter.clone(),
        join.join_type,
        join.join_constraint,
        join.null_equality,
        join.null_aware,
    )?;
    Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(
        predicate,
        Arc::new(LogicalPlan::Join(join)),
    )?)))
}

fn conjuncts(
    predicate: &Expr,
    left: &mut Arc<LogicalPlan>,
    right: &mut Arc<LogicalPlan>,
    join_type: JoinType,
    folds: &Folds,
) -> Result<(Expr, bool)> {
    let mut parts = Vec::new();
    let mut rewritten = false;
    for part in split_conjunction(predicate) {
        let (nonnull, inner) = match part {
            Expr::ScalarFunction(function)
                if function.func.name() == crate::decimal_cast::SPARK_NONNULL_NAME
                    && function.args.len() == 1 =>
            {
                (Some(function), &function.args[0])
            }
            other => (None, other),
        };
        let Expr::BinaryExpr(BinaryExpr {
            left: one,
            op: op @ (Operator::Eq | Operator::IsNotDistinctFrom),
            right: other,
        }) = inner
        else {
            parts.push(part.clone());
            continue;
        };
        let Some((one, other)) = sides(one, other, left, right) else {
            parts.push(part.clone());
            continue;
        };
        match keyed(one, other, left, right, join_type, folds)? {
            Keyed::Pair(pair) => {
                rewritten = true;
                let (one, other) = *pair;
                let pair = compared(one, *op, other);
                parts.push(match nonnull {
                    Some(function) => Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::clone(&function.func),
                        vec![pair],
                    )),
                    None => pair,
                });
            }
            Keyed::Pushed => {
                rewritten = true;
                parts.push(part.clone());
            }
            Keyed::Kept => parts.push(part.clone()),
        }
    }
    let predicate = conjunction(parts).unwrap_or_else(|| predicate.clone());
    Ok((predicate, rewritten))
}

fn sides<'e>(
    one: &'e Expr,
    other: &'e Expr,
    left: &LogicalPlan,
    right: &LogicalPlan,
) -> Option<(&'e Expr, &'e Expr)> {
    let within = |expr: &Expr, plan: &LogicalPlan| {
        let columns = expr.column_refs();
        !columns.is_empty()
            && columns
                .iter()
                .all(|column| plan.schema().has_column(column))
    };
    if within(one, left) && within(other, right) {
        Some((one, other))
    } else if within(one, right) && within(other, left) {
        Some((other, one))
    } else {
        None
    }
}

fn keyed(
    left_key: &Expr,
    right_key: &Expr,
    left: &mut Arc<LogicalPlan>,
    right: &mut Arc<LogicalPlan>,
    join_type: JoinType,
    folds: &Folds,
) -> Result<Keyed> {
    for made_left in [true, false] {
        let (made, constant, made_plan, constant_plan) = if made_left {
            (left_key, right_key, left.as_ref(), right.as_ref())
        } else {
            (right_key, left_key, right.as_ref(), left.as_ref())
        };
        match one_way(
            made,
            constant,
            made_plan,
            constant_plan,
            made_left,
            join_type,
            folds,
        )? {
            Some(Key::Pair(made, constant)) => {
                return Ok(Keyed::Pair(Box::new(if made_left {
                    (made, constant)
                } else {
                    (constant, made)
                })));
            }
            Some(Key::Pushed(made_left, plan)) => {
                if made_left {
                    *left = Arc::new(plan);
                } else {
                    *right = Arc::new(plan);
                }
                return Ok(Keyed::Pushed);
            }
            None => {}
        }
    }
    Ok(Keyed::Kept)
}

fn one_way(
    made: &Expr,
    constant: &Expr,
    made_plan: &LogicalPlan,
    constant_plan: &LogicalPlan,
    made_left: bool,
    join_type: JoinType,
    folds: &Folds,
) -> Result<Option<Key>> {
    let union = pushable(join_type, made_left)
        && single_column(constant)
            .and_then(|column| {
                constant_plan
                    .schema()
                    .qualified_field_from_column(column)
                    .ok()
            })
            .is_some_and(|(_, field)| is_ltz_timestamp(field.data_type()));
    let Some(value) = key_constant(constant, constant_plan, folds, false)
        .or_else(|| union.then(|| key_constant(constant, constant_plan, folds, true))?)
    else {
        return Ok(None);
    };
    if !is_ltz_timestamp(&value.data_type()) {
        return Ok(None);
    }
    let made_schema = made_plan.schema();
    if let Some(wall) = read_back_wall(made, made_schema) {
        let wall = peeled(wall, made_schema);
        if !wall.any_column_refs() {
            return Ok(None);
        }
        let Some((_, Some(_))) = returning_wall(&value, &value.data_type(), folds) else {
            return Ok(None);
        };
        return Ok(Some(match made_wall_source(&wall, made_schema) {
            Some(source) => Key::Pair(source.clone(), constant.clone()),
            None => Key::Pair(wall, made_wall(constant)),
        }));
    }
    let Expr::Column(column) = made else {
        return Ok(None);
    };
    if !pushable(join_type, made_left) {
        return Ok(None);
    }
    let Ok(index) = made_schema.index_of_column(column) else {
        return Ok(None);
    };
    Ok(pushed(made_plan, index, &value, folds)?.map(|plan| Key::Pushed(made_left, plan)))
}

fn pushable(join_type: JoinType, made_left: bool) -> bool {
    match join_type {
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi => true,
        JoinType::Right | JoinType::RightAnti => made_left,
        JoinType::Left | JoinType::LeftAnti => !made_left,
        JoinType::Full | JoinType::LeftMark | JoinType::RightMark => false,
    }
}

fn key_constant(key: &Expr, plan: &LogicalPlan, folds: &Folds, union: bool) -> Option<ScalarValue> {
    let column = single_column(key)?;
    let index = plan.schema().index_of_column(column).ok()?;
    let value = propagated(plan, index, folds, union)?;
    let column = column.clone();
    let substituted = key
        .clone()
        .transform(|node| {
            Ok(match node {
                Expr::Column(found) if found == column => {
                    Transformed::yes(Expr::Literal(value.clone(), None))
                }
                other => Transformed::no(other),
            })
        })
        .ok()?
        .data;
    folds.constant(&substituted, plan.schema())
}

fn propagated(plan: &LogicalPlan, index: usize, folds: &Folds, union: bool) -> Option<ScalarValue> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => propagated(&alias.input, index, folds, union),
        LogicalPlan::Filter(filter) => propagated(&filter.input, index, folds, union),
        LogicalPlan::Sort(sort) => propagated(&sort.input, index, folds, union),
        LogicalPlan::Distinct(Distinct::All(input)) => propagated(input, index, folds, union),
        LogicalPlan::Limit(limit) => propagated(&limit.input, index, folds, union),
        LogicalPlan::Union(inputs) if union => {
            let mut values = inputs
                .inputs
                .iter()
                .map(|input| propagated(input, index, folds, union));
            let first = values.next()??;
            values
                .all(|value| value.as_ref() == Some(&first))
                .then_some(first)
        }
        LogicalPlan::Aggregate(aggregate) => {
            if aggregate
                .group_expr
                .iter()
                .any(|expr| matches!(expr, Expr::GroupingSet(_)))
            {
                return None;
            }
            match aggregate.group_expr.get(index)?.clone().unalias() {
                Expr::Column(column) => {
                    let inner = aggregate.input.schema().index_of_column(&column).ok()?;
                    propagated(&aggregate.input, inner, folds, union)
                }
                expr => folds
                    .constant(&expr, aggregate.input.schema())
                    .filter(|value| !value.is_null()),
            }
        }
        LogicalPlan::Projection(projection) => {
            if over_values(&projection.input) {
                return None;
            }
            match projection.expr.get(index)?.clone().unalias() {
                Expr::Column(column) => {
                    let inner = projection.input.schema().index_of_column(&column).ok()?;
                    propagated(&projection.input, inner, folds, union)
                }
                expr => folds
                    .constant(&expr, projection.input.schema())
                    .filter(|value| !value.is_null()),
            }
        }
        _ => None,
    }
}

fn over_values(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Values(_) => true,
        LogicalPlan::SubqueryAlias(alias) => over_values(&alias.input),
        LogicalPlan::Projection(projection) => over_values(&projection.input),
        LogicalPlan::Filter(filter) => over_values(&filter.input),
        LogicalPlan::Limit(limit) => over_values(&limit.input),
        _ => false,
    }
}

fn pushed(
    plan: &LogicalPlan,
    index: usize,
    value: &ScalarValue,
    folds: &Folds,
) -> Result<Option<LogicalPlan>> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => {
            let Some(input) = pushed(&alias.input, index, value, folds)? else {
                return Ok(None);
            };
            Ok(Some(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(input),
                alias.alias.clone(),
            )?)))
        }
        LogicalPlan::Projection(projection) => {
            if over_values(&projection.input) {
                return Ok(None);
            }
            let Some(expr) = projection.expr.get(index) else {
                return Ok(None);
            };
            let expr = expr.clone().unalias();
            let walls = Walls {
                schema: projection.input.schema().as_ref(),
                folds,
                hoisted: false,
                every_kind: false,
            };
            let literal = Expr::Literal(value.clone(), None);
            let Some(predicate) = compared_walls(&expr, Operator::Eq, &literal, &walls) else {
                return Ok(None);
            };
            if let LogicalPlan::Filter(filter) = projection.input.as_ref()
                && split_conjunction(&filter.predicate).contains(&&predicate)
            {
                return Ok(None);
            }
            let filter = Filter::try_new(predicate, Arc::clone(&projection.input))?;
            Ok(Some(LogicalPlan::Projection(
                Projection::try_new_with_schema(
                    projection.expr.clone(),
                    Arc::new(LogicalPlan::Filter(filter)),
                    Arc::clone(&projection.schema),
                )?,
            )))
        }
        _ => Ok(None),
    }
}

pub(super) fn using_output(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Projection(projection) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let join = match projection.input.as_ref() {
        LogicalPlan::Join(join) => join,
        LogicalPlan::Filter(filter) => match filter.input.as_ref() {
            LogicalPlan::Join(join) => join,
            _ => return Ok(Transformed::no(plan)),
        },
        _ => return Ok(Transformed::no(plan)),
    };
    if join.join_constraint != JoinConstraint::Using || join.join_type != JoinType::Right {
        return Ok(Transformed::no(plan));
    }
    let mut chosen: Vec<(Column, Column)> = Vec::new();
    for (left_key, right_key) in &join.on {
        let (Some(left_column), Some(right_column)) =
            (single_column(left_key), single_column(right_key))
        else {
            continue;
        };
        let typed = |plan: &LogicalPlan, column: &Column| {
            plan.schema()
                .qualified_field_from_column(column)
                .ok()
                .map(|(_, field)| field.data_type().clone())
        };
        let (Some(left_type), Some(right_type)) = (
            typed(&join.left, left_column),
            typed(&join.right, right_column),
        ) else {
            continue;
        };
        let mixed = (left_type == naive_micros() && is_ltz_timestamp(&right_type))
            || (is_ltz_timestamp(&left_type) && right_type == naive_micros());
        if !mixed {
            continue;
        }
        chosen.push((left_column.clone(), right_column.clone()));
    }
    if chosen.is_empty() {
        return Ok(Transformed::no(plan));
    }
    let mut changed = false;
    let exprs = projection
        .expr
        .iter()
        .map(|expr| match expr {
            Expr::Column(column) => match chosen.iter().find(|(other, _)| other == column) {
                Some((_, kept)) => {
                    changed = true;
                    Expr::Column(kept.clone())
                        .alias_qualified(column.relation.clone(), column.name.clone())
                }
                None => expr.clone(),
            },
            other => other.clone(),
        })
        .collect::<Vec<_>>();
    if !changed {
        return Ok(Transformed::no(plan));
    }
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new(exprs, Arc::clone(&projection.input))?,
    )))
}

fn single_column(key: &Expr) -> Option<&Column> {
    let columns = key.column_refs();
    let [column] = columns.into_iter().collect::<Vec<_>>()[..] else {
        return None;
    };
    Some(column)
}
