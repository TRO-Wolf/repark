use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::expr::{BinaryExpr, InSubquery};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    Aggregate, Distinct, Expr, FetchType, LogicalPlan, Operator, Projection, SkipType, Subquery,
    SubqueryAlias, lit,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::prelude::SessionContext;
use repark_iceberg::write::idents::quote_ident_spark;
use repark_iceberg::write::merge::MergeSpec;

const CARD: &str = "EXISTS-OVER-AGGREGATE-1";

#[derive(Debug)]
pub struct ReparkUngroupedSubqueryPredicate;

impl OptimizerRule for ReparkUngroupedSubqueryPredicate {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !holds_predicate_subquery(&plan) {
            return Ok(Transformed::no(plan));
        }
        let filter = matches!(plan, LogicalPlan::Filter(_));
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let saved = names.save(&expr);
            let expr = if filter {
                expr.transform_down(filter_in_as_comparison)?
            } else {
                Transformed::no(expr)
            };
            Ok(expr
                .transform_data(|expr| expr.transform_down(ungrouped_predicate))?
                .update_data(|expr| saved.restore(expr)))
        })
    }

    fn name(&self) -> &'static str {
        "repark_ungrouped_subquery_predicate"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }
}

fn holds_predicate_subquery(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let walked = plan.apply_expressions(|expr| {
        found = expr.exists(|node| Ok(matches!(node, Expr::Exists(_) | Expr::InSubquery(_))))?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found || walked.is_err()
}

fn filter_in_as_comparison(expr: Expr) -> Result<Transformed<Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::And | Operator::Or,
            ..
        }) => Ok(Transformed::no(expr)),
        Expr::InSubquery(in_subquery)
            if !in_subquery.negated && over_correlated_aggregate(&in_subquery.subquery) =>
        {
            Ok(Transformed::new(
                in_as_scalar_comparison(in_subquery)?,
                true,
                TreeNodeRecursion::Jump,
            ))
        }
        other => Ok(Transformed::new(other, false, TreeNodeRecursion::Jump)),
    }
}

fn ungrouped_predicate(expr: Expr) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Exists(exists) if over_correlated_aggregate(&exists.subquery) => {
            let shape = if exists.negated {
                "NOT EXISTS"
            } else {
                "EXISTS"
            };
            let rows = result_rows(&exists.subquery.subquery)
                .map_err(|why| ungrouped_refusal(shape, &why))?;
            Ok(Transformed::yes(lit((rows > 0) != exists.negated)))
        }
        Expr::InSubquery(in_subquery) if over_correlated_aggregate(&in_subquery.subquery) => {
            let (shape, why) = if in_subquery.negated {
                (
                    "NOT IN",
                    "RePark has no rewrite of NOT IN here whose answer it has measured",
                )
            } else {
                (
                    "IN",
                    "IN is rewritten only as a WHERE condition joined by AND or OR, because Spark \
                     answers false where the rewrite would answer NULL",
                )
            };
            Err(ungrouped_refusal(shape, why))
        }
        other => Ok(Transformed::no(other)),
    }
}

fn in_as_scalar_comparison(in_subquery: InSubquery) -> Result<Expr> {
    let InSubquery {
        expr,
        subquery,
        negated: _,
    } = in_subquery;
    let columns = subquery.subquery.schema().fields().len();
    let refused = if columns == 1 {
        single_aggregate_row(&subquery.subquery).err()
    } else {
        Some(format!("the subquery returns {columns} columns"))
    };
    if let Some(why) = refused {
        return Err(ungrouped_refusal("IN", &why));
    }
    Ok(Expr::BinaryExpr(BinaryExpr::new(
        expr,
        Operator::Eq,
        Box::new(Expr::ScalarSubquery(subquery)),
    )))
}

pub(super) fn over_correlated_aggregate(subquery: &Subquery) -> bool {
    subquery
        .subquery
        .exists(|node| {
            Ok(match node {
                LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
                    reads_outer_row(node)
                }
                LogicalPlan::Aggregate(aggregate) if groups_by_sets(aggregate) => {
                    reads_outer_row(&subquery.subquery)
                }
                _ => false,
            })
        })
        .unwrap_or(true)
}

fn groups_by_sets(aggregate: &Aggregate) -> bool {
    aggregate
        .group_expr
        .iter()
        .any(|key| matches!(key, Expr::GroupingSet(_)))
}

fn holds_ungrouped_subquery(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let walked = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr.exists(|node| {
                Ok(match node {
                    Expr::Exists(exists) => over_correlated_aggregate(&exists.subquery),
                    Expr::InSubquery(in_subquery) => {
                        over_correlated_aggregate(&in_subquery.subquery)
                    }
                    _ => false,
                })
            })?;
            Ok(stop_when(found))
        })?;
        Ok(stop_when(found))
    });
    found || walked.is_err()
}

fn stop_when(found: bool) -> TreeNodeRecursion {
    if found {
        TreeNodeRecursion::Stop
    } else {
        TreeNodeRecursion::Continue
    }
}

pub async fn ungrouped_merge_condition_refusal(
    ctx: &SessionContext,
    catalog: &str,
    spec: &MergeSpec,
) -> Option<DataFusionError> {
    let target = std::iter::once(catalog.to_string())
        .chain(spec.target.namespace().iter().cloned())
        .chain(std::iter::once(spec.target.name().to_string()))
        .map(|part| plain_or_quoted(&part))
        .collect::<Vec<_>>()
        .join(".");
    let from = format!(
        "{target} AS {} CROSS JOIN {} AS {}",
        spec.target_alias, spec.source_from_sql, spec.source_alias
    );
    let conditions = std::iter::once(("SEARCH", Some(spec.on_sql.as_str())))
        .chain(
            spec.matched
                .iter()
                .map(|clause| ("MATCHED", clause.predicate_sql.as_deref())),
        )
        .chain(
            spec.not_matched
                .iter()
                .map(|clause| ("NOT MATCHED", clause.predicate_sql.as_deref())),
        )
        .chain(
            spec.not_matched_by_source
                .iter()
                .map(|clause| ("NOT MATCHED BY SOURCE", clause.predicate_sql.as_deref())),
        );
    for (seat, condition) in conditions {
        let Some(condition) = condition else {
            continue;
        };
        if !condition.to_ascii_lowercase().contains("select") {
            continue;
        }
        let probe = format!("SELECT 1 FROM {from} WHERE {condition}");
        let unplanned = match ctx.state().create_logical_plan(&probe).await {
            Ok(plan) if holds_ungrouped_subquery(&plan) => Some(String::new()),
            Ok(_) => None,
            Err(error) => Some(format!(
                " RePark could not plan the condition to check it: {error}."
            )),
        };
        if let Some(note) = unplanned {
            return Some(DataFusionError::Plan(format!(
                "[UNSUPPORTED_MERGE_CONDITION.SUBQUERY] MERGE operation contains unsupported \
                 {seat} condition. Subqueries are not allowed: {condition}.{note} RePark refuses a \
                 [NOT] EXISTS or IN over a correlated aggregate in a MERGE condition before any \
                 write ({CARD})"
            )));
        }
    }
    None
}

fn plain_or_quoted(part: &str) -> String {
    let plain = part
        .chars()
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        part.to_string()
    } else {
        quote_ident_spark(part)
    }
}

fn reads_outer_row(plan: &LogicalPlan) -> bool {
    plan.apply_with_subqueries(|node| {
        Ok(if node.contains_outer_reference() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })
    .map_or(true, |recursion| recursion == TreeNodeRecursion::Stop)
}

fn result_rows(plan: &LogicalPlan) -> std::result::Result<usize, String> {
    if plan.contains_outer_reference() {
        return Err(outer_above(plan));
    }
    match plan {
        LogicalPlan::Aggregate(aggregate) if groups_by_sets(aggregate) => {
            Err(grouping_sets_refusal(plan))
        }
        LogicalPlan::Projection(Projection { input, .. })
        | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. })
        | LogicalPlan::Distinct(Distinct::All(input)) => result_rows(input),
        LogicalPlan::Sort(sort) => {
            Ok(result_rows(&sort.input)?.min(sort.fetch.unwrap_or(usize::MAX)))
        }
        LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => Ok(1),
        LogicalPlan::Aggregate(aggregate)
            if !aggregate
                .group_expr
                .iter()
                .any(|key| matches!(key, Expr::GroupingSet(_))) =>
        {
            result_rows(&aggregate.input)
        }
        LogicalPlan::Limit(limit) => match (limit.get_skip_type(), limit.get_fetch_type()) {
            (Ok(SkipType::Literal(skip)), Ok(FetchType::Literal(fetch))) => {
                let rows = result_rows(&limit.input)?.saturating_sub(skip);
                Ok(rows.min(fetch.unwrap_or(usize::MAX)))
            }
            _ => Err("its LIMIT or OFFSET is not a literal".to_string()),
        },
        other => Err(path_refusal(other)),
    }
}

fn single_aggregate_row(plan: &LogicalPlan) -> std::result::Result<(), String> {
    if plan.contains_outer_reference() {
        return Err(outer_above(plan));
    }
    match plan {
        LogicalPlan::Aggregate(aggregate) if groups_by_sets(aggregate) => {
            Err(grouping_sets_refusal(plan))
        }
        LogicalPlan::Projection(Projection { input, .. })
        | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => single_aggregate_row(input),
        LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => Ok(()),
        other => Err(path_refusal(other)),
    }
}

fn grouping_sets_refusal(plan: &LogicalPlan) -> String {
    format!(
        "the aggregate groups by GROUPING SETS, ROLLUP or CUBE, which Spark refuses over an outer \
         column, in `{}`",
        plan.display()
    )
}

fn outer_above(plan: &LogicalPlan) -> String {
    format!(
        "an outer column is read at or above the aggregate, in `{}`",
        plan.display()
    )
}

fn path_refusal(plan: &LogicalPlan) -> String {
    let kind = match plan {
        LogicalPlan::Filter(_) => "a HAVING or WHERE filter",
        LogicalPlan::Aggregate(_) => "a grouped aggregate",
        LogicalPlan::Limit(_) => "a LIMIT or OFFSET",
        LogicalPlan::Sort(_) => "an ORDER BY",
        LogicalPlan::Distinct(_) => "a DISTINCT",
        LogicalPlan::Window(_) => "a window",
        LogicalPlan::Join(_) => "a join",
        LogicalPlan::Union(_) => "a set operation",
        _ => "a plan node",
    };
    format!(
        "{kind} sits between the subquery result and its aggregate, in `{}`",
        plan.display()
    )
}

fn ungrouped_refusal(shape: &str, why: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "{shape} over a correlated subquery whose ungrouped aggregate reads the outer row is \
         refused: {why}. DataFusion's subquery decorrelation answers this shape with wrong rows \
         ({CARD}); RePark rewrites it only where the aggregate's single row decides the answer"
    ))
}
