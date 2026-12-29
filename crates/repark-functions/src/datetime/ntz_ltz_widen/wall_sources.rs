use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, Filter, LogicalPlan, Operator, Projection, SubqueryAlias,
};

use crate::instant_ts::is_ltz_timestamp;
use crate::spark_string_timestamp::is_string_type;
use crate::spark_type_planner::is_written_field;

struct Source<'p> {
    alias: Option<&'p SubqueryAlias>,
    projection: &'p Projection,
}

impl Source<'_> {
    fn of(input: &LogicalPlan) -> Option<Source<'_>> {
        match input {
            LogicalPlan::SubqueryAlias(alias) => match alias.input.as_ref() {
                LogicalPlan::Projection(projection) => Some(Source {
                    alias: Some(alias),
                    projection,
                }),
                _ => None,
            },
            LogicalPlan::Projection(projection) => Some(Source {
                alias: None,
                projection,
            }),
            _ => None,
        }
    }

    fn schema(&self) -> &DFSchema {
        match self.alias {
            Some(alias) => alias.schema.as_ref(),
            None => self.projection.schema.as_ref(),
        }
    }

    fn definitions(&self) -> Vec<(Column, Expr)> {
        self.schema()
            .columns()
            .into_iter()
            .zip(
                self.projection
                    .expr
                    .iter()
                    .map(|expr| unaliased(expr).clone()),
            )
            .collect()
    }

    fn walled(&self, definitions: &[(Column, Expr)]) -> Vec<Column> {
        let input = self.projection.input.schema();
        definitions
            .iter()
            .filter(|(_, definition)| super::made_wall_source(definition, input).is_some())
            .map(|(column, _)| column.clone())
            .collect()
    }

    fn plain(&self) -> bool {
        self.projection.expr.iter().all(plain)
    }

    fn makes_walls(&self) -> bool {
        let input = self.projection.input.schema();
        self.projection
            .expr
            .iter()
            .any(|expr| super::made_wall_source(unaliased(expr), input).is_some())
    }
}

fn unaliased(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    }
}

fn reads_walled(expr: &Expr, walled: &[Column]) -> bool {
    expr.exists(|node| {
        Ok(matches!(node, Expr::Cast(cast)
            if is_ltz_timestamp(cast.field.data_type())
                && matches!(cast.expr.as_ref(), Expr::Column(column) if walled.contains(column))))
    })
    .unwrap_or(false)
}

fn plain(expr: &Expr) -> bool {
    !expr
        .exists(|node| {
            Ok(match node {
                Expr::ScalarFunction(function) => {
                    node.is_volatile_node()
                        && !super::wall_fold::session_calendar(function.func.name())
                }
                Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::OuterReferenceColumn(..)
                | Expr::Placeholder(_)
                | Expr::WindowFunction(_)
                | Expr::AggregateFunction(_) => true,
                _ => false,
            })
        })
        .unwrap_or(true)
}

fn substituted(expr: Expr, definitions: &[(Column, Expr)]) -> Result<Expr> {
    expr.transform(|node| {
        let found = match &node {
            Expr::Column(column) => definitions
                .iter()
                .find(|(defined, _)| defined == column)
                .map(|(_, definition)| definition.clone()),
            _ => None,
        };
        Ok(match found {
            Some(definition) => Transformed::new(definition, true, TreeNodeRecursion::Jump),
            None => Transformed::no(node),
        })
    })
    .map(|rewritten| rewritten.data)
}

fn coerced_text(bound: &Expr, schema: &DFSchema) -> bool {
    match bound {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            !is_written_field(field)
                && expr
                    .get_type(schema)
                    .is_ok_and(|source| is_string_type(&source))
        }
        _ => false,
    }
}

fn halved(predicate: Expr, walled: &[Column], schema: &DFSchema) -> Result<Expr> {
    predicate
        .transform(|node| {
            let Expr::Between(between) = &node else {
                return Ok(Transformed::no(node));
            };
            if !reads_walled(&between.expr, walled)
                || coerced_text(&between.low, schema)
                || coerced_text(&between.high, schema)
            {
                return Ok(Transformed::no(node));
            }
            let half = |op: Operator, bound: &Expr| {
                Expr::BinaryExpr(BinaryExpr::new(
                    between.expr.clone(),
                    op,
                    Box::new(bound.clone()),
                ))
            };
            let within = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(half(Operator::GtEq, &between.low)),
                Operator::And,
                Box::new(half(Operator::LtEq, &between.high)),
            ));
            Ok(Transformed::yes(if between.negated {
                Expr::Not(Box::new(within))
            } else {
                within
            }))
        })
        .map(|rewritten| rewritten.data)
}

fn references(expr: &Expr, column: &Column) -> usize {
    let mut count = 0;
    let _ = expr.apply(|node| {
        if matches!(node, Expr::Column(found) if found == column) {
            count += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    count
}

pub(super) fn pushed_filter(
    plan: LogicalPlan,
    localize: &dyn Fn(LogicalPlan) -> Result<LogicalPlan>,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let Some(source) = Source::of(filter.input.as_ref()).filter(Source::makes_walls) else {
        return Ok(Transformed::no(plan));
    };
    let definitions = source.definitions();
    let walled = source.walled(&definitions);
    if walled.is_empty()
        || !reads_walled(&filter.predicate, &walled)
        || !plain(&filter.predicate)
        || !source.plain()
    {
        return Ok(Transformed::no(plan));
    }
    let halves = halved(filter.predicate.clone(), &walled, filter.input.schema())?;
    let predicate = substituted(halves, &definitions)?;
    let inner = localize(LogicalPlan::Filter(Filter::try_new(
        predicate,
        Arc::clone(&source.projection.input),
    )?))?;
    let projection = LogicalPlan::Projection(Projection::try_new_with_schema(
        source.projection.expr.clone(),
        Arc::new(inner),
        Arc::clone(&source.projection.schema),
    )?);
    Ok(Transformed::yes(match source.alias {
        Some(alias) => LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::new(projection),
            alias.alias.clone(),
        )?),
        None => projection,
    }))
}

pub(super) fn merged_projection(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Projection(outer) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let Some(source) = Source::of(outer.input.as_ref()).filter(Source::makes_walls) else {
        return Ok(Transformed::no(plan));
    };
    let definitions = source.definitions();
    let walled = source.walled(&definitions);
    if walled.is_empty()
        || !outer.expr.iter().any(|expr| reads_walled(expr, &walled))
        || !outer.expr.iter().all(plain)
        || !source.plain()
    {
        return Ok(Transformed::no(plan));
    }
    let once = definitions.iter().all(|(column, definition)| {
        matches!(definition, Expr::Column(_) | Expr::Literal(..))
            || outer
                .expr
                .iter()
                .map(|expr| references(expr, column))
                .sum::<usize>()
                <= 1
    });
    if !once {
        return Ok(Transformed::no(plan));
    }
    let name_preserver = NamePreserver::new(&plan);
    let exprs = outer
        .expr
        .iter()
        .map(|expr| {
            let saved = name_preserver.save(expr);
            Ok(saved.restore(substituted(expr.clone(), &definitions)?))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new_with_schema(
            exprs,
            Arc::clone(&source.projection.input),
            Arc::clone(&outer.schema),
        )?,
    )))
}
