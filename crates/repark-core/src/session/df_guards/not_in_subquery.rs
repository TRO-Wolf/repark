use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result};
use datafusion::logical_expr::expr::{Exists, InSubquery};
use datafusion::logical_expr::utils::{conjunction, split_conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    Distinct, Expr, ExprSchemable, Filter, JoinType, Limit, LogicalPlan, Sort, Subquery,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::ungrouped_subquery::over_correlated_aggregate;

const CORRELATED_CARD: &str = "DML-CORRELATED-NOT-IN-NULL-KEY-1";
const NESTED_CARD: &str = "NOT-IN-SUBQUERY-DISJUNCT-1";

#[derive(Debug)]
pub struct ReparkNotInSubquery;

impl OptimizerRule for ReparkNotInSubquery {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !holds_in_subquery(&plan) {
            return Ok(Transformed::no(plan));
        }
        check_positions(&plan)?;
        match plan {
            LogicalPlan::Filter(filter) if holds_rewrite(&filter) => {
                Ok(Transformed::yes(rewrite_filter(filter)?))
            }
            other => Ok(Transformed::no(other)),
        }
    }

    fn name(&self) -> &'static str {
        "repark_not_in_subquery"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }
}

#[must_use]
pub fn is_not_in_subquery_refusal(error: &DataFusionError) -> bool {
    let text = error.to_string();
    text.contains(CORRELATED_CARD) || text.contains(NESTED_CARD)
}

fn holds_in_subquery(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let walked = plan.apply_expressions(|expr| {
        found = expr.exists(|node| Ok(matches!(node, Expr::InSubquery(_))))?;
        Ok(stop_when(found))
    });
    found || walked.is_err()
}

fn check_positions(plan: &LogicalPlan) -> Result<()> {
    match plan {
        LogicalPlan::Filter(filter) => split_conjunction(&filter.predicate)
            .into_iter()
            .try_for_each(|conjunct| check_conjunct(conjunct, plan, filter.input.schema(), None)),
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            join.on.iter().try_for_each(|(left, right)| {
                check_nested(left, plan)?;
                check_nested(right, plan)
            })?;
            join.filter.as_ref().map_or(Ok(()), |condition| {
                split_conjunction(condition)
                    .into_iter()
                    .try_for_each(|conjunct| {
                        check_conjunct(conjunct, plan, &join.schema, Some("it is a join condition"))
                    })
            })
        }
        LogicalPlan::TableScan(scan) => scan
            .filters
            .iter()
            .flat_map(split_conjunction)
            .try_for_each(|conjunct| {
                check_conjunct(
                    conjunct,
                    plan,
                    &scan.projected_schema,
                    Some("it is pushed into a table scan"),
                )
            }),
        other => {
            let mut checked = Ok(());
            other.apply_expressions(|expr| {
                checked = check_nested(expr, other);
                Ok(stop_when(checked.is_err()))
            })?;
            checked
        }
    }
}

fn check_conjunct(
    conjunct: &Expr,
    node: &LogicalPlan,
    outer: &DFSchema,
    not_a_filter: Option<&str>,
) -> Result<()> {
    let Some(in_subquery) = not_in(conjunct) else {
        return check_nested(conjunct, node);
    };
    check_nested(&in_subquery.expr, node)?;
    if over_correlated_aggregate(&in_subquery.subquery) || !correlated(&in_subquery.subquery, outer)
    {
        return Ok(());
    }
    let refused = match not_a_filter {
        None => rewrite_refusal(in_subquery, outer),
        Some(why) => Some(why.to_string()),
    };
    refused.map_or(Ok(()), |why| Err(correlated_refusal(&why)))
}

fn check_nested(expr: &Expr, node: &LogicalPlan) -> Result<()> {
    let mut refused = None;
    expr.apply(|part| {
        if let Some(in_subquery) = not_in(part)
            && !over_correlated_aggregate(&in_subquery.subquery)
            && !both_sides_not_null(in_subquery, node)
        {
            refused = Some(nested_refusal());
        }
        Ok(stop_when(refused.is_some()))
    })?;
    refused.map_or(Ok(()), Err)
}

fn not_in(expr: &Expr) -> Option<&InSubquery> {
    match expr {
        Expr::InSubquery(in_subquery) if in_subquery.negated => Some(in_subquery),
        Expr::Not(inner) => match inner.as_ref() {
            Expr::InSubquery(in_subquery) if !in_subquery.negated => Some(in_subquery),
            _ => None,
        },
        _ => None,
    }
}

fn correlated(subquery: &Subquery, outer: &DFSchema) -> bool {
    let own = subquery
        .subquery
        .exists(|node| Ok(node.contains_outer_reference()))
        .unwrap_or(true);
    let mut nested = false;
    let walked = subquery.subquery.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            nested = expr.exists(|part| {
                Ok(matches!(part, Expr::OuterReferenceColumn(_, column) if outer.has_column(column)))
            })?;
            Ok(stop_when(nested))
        })?;
        Ok(stop_when(nested))
    });
    own || nested || walked.is_err()
}

fn holds_rewrite(filter: &Filter) -> bool {
    let outer = filter.input.schema();
    split_conjunction(&filter.predicate)
        .into_iter()
        .any(|conjunct| not_in(conjunct).is_some_and(|in_subquery| rewritten(in_subquery, outer)))
}

fn rewritten(in_subquery: &InSubquery, outer: &DFSchema) -> bool {
    correlated(&in_subquery.subquery, outer) && !over_correlated_aggregate(&in_subquery.subquery)
}

fn rewrite_filter(filter: Filter) -> Result<LogicalPlan> {
    let Filter {
        predicate, input, ..
    } = filter;
    let conjuncts = split_conjunction_owned(predicate)
        .into_iter()
        .map(|conjunct| match owned_not_in(conjunct) {
            Ok(in_subquery) if rewritten(&in_subquery, input.schema()) => {
                as_not_exists(in_subquery, input.schema())
            }
            Ok(in_subquery) => Ok(Expr::InSubquery(in_subquery)),
            Err(other) => Ok(other),
        })
        .collect::<Result<Vec<_>>>()?;
    let predicate = conjunction(conjuncts)
        .ok_or_else(|| DataFusionError::Internal("a filter lost its predicate".to_string()))?;
    Ok(LogicalPlan::Filter(Filter::try_new(predicate, input)?))
}

fn owned_not_in(expr: Expr) -> std::result::Result<InSubquery, Expr> {
    match expr {
        Expr::InSubquery(in_subquery) if in_subquery.negated => Ok(in_subquery),
        Expr::Not(inner) => match *inner {
            Expr::InSubquery(in_subquery) if !in_subquery.negated => Ok(InSubquery {
                negated: true,
                ..in_subquery
            }),
            other => Err(Expr::Not(Box::new(other))),
        },
        other => Err(other),
    }
}

fn as_not_exists(in_subquery: InSubquery, outer: &DFSchema) -> Result<Expr> {
    let InSubquery { expr, subquery, .. } = in_subquery;
    let key = expr
        .transform(|part| match part {
            Expr::Column(column) => {
                let (_, field) = outer.qualified_field_from_column(&column)?;
                Ok(Transformed::yes(Expr::OuterReferenceColumn(
                    Arc::clone(field),
                    column,
                )))
            }
            other => Ok(Transformed::no(other)),
        })?
        .data;
    let value = Expr::Column(Column::from(subquery.subquery.schema().qualified_field(0)));
    let equal = value.eq(key);
    let condition = equal.clone().or(equal.is_null());
    let plan = Arc::new(LogicalPlan::Filter(Filter::try_new(
        condition,
        subquery.subquery,
    )?));
    Ok(Expr::Exists(Exists {
        subquery: Subquery {
            outer_ref_columns: plan.all_out_ref_exprs(),
            subquery: plan,
            spans: subquery.spans,
        },
        negated: true,
    }))
}

fn rewrite_refusal(in_subquery: &InSubquery, outer: &DFSchema) -> Option<String> {
    let set = in_subquery.subquery.subquery.as_ref();
    let columns = set.schema().fields().len();
    if columns != 1 {
        return Some(format!(
            "the subquery returns {columns} columns, a tuple key"
        ));
    }
    let key = in_subquery.expr.as_ref();
    if holds_subquery(key) {
        return Some("the key holds a subquery".to_string());
    }
    if key.contains_outer() {
        return Some("the key reads a column of an enclosing query".to_string());
    }
    if key.is_volatile() {
        return Some("the key is not deterministic".to_string());
    }
    let key_type = match key.get_type(outer) {
        Ok(key_type) => key_type,
        Err(error) => return Some(format!("RePark could not type the key: {error}")),
    };
    let set_type = set.schema().field(0).data_type();
    if &key_type != set_type {
        return Some(format!(
            "the key is {key_type} and the subquery column is {set_type}"
        ));
    }
    if !measured_key_type(&key_type) {
        return Some(format!("RePark has not measured a key of type {key_type}"));
    }
    set_shape_refusal(set, outer)
}

fn measured_key_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

fn set_shape_refusal(set: &LogicalPlan, outer: &DFSchema) -> Option<String> {
    let mut refused = None;
    let walked = set.apply(|node| {
        refused = node_refusal(node, outer);
        Ok(stop_when(refused.is_some()))
    });
    match walked {
        Ok(_) => refused,
        Err(error) => Some(format!("RePark could not walk the subquery: {error}")),
    }
}

fn node_refusal(node: &LogicalPlan, outer: &DFSchema) -> Option<String> {
    if !matches!(
        node,
        LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::TableScan(_)
    ) {
        let shown = node.display().to_string();
        let kind = shown.split(':').next().unwrap_or("plan");
        return Some(format!(
            "the subquery holds a {kind} node, a shape RePark has not measured"
        ));
    }
    let mut refused = None;
    let walked = node.apply_expressions(|expr| {
        refused = expression_refusal(expr, node, outer);
        Ok(stop_when(refused.is_some()))
    });
    match walked {
        Ok(_) => refused,
        Err(error) => Some(format!("RePark could not walk the subquery: {error}")),
    }
}

fn expression_refusal(expr: &Expr, node: &LogicalPlan, outer: &DFSchema) -> Option<String> {
    if holds_subquery(expr) {
        return Some("the subquery holds another subquery".to_string());
    }
    if !expr.contains_outer() {
        return None;
    }
    if !matches!(node, LogicalPlan::Filter(_)) {
        return Some("the subquery reads the outer row outside its WHERE".to_string());
    }
    let foreign = expr
        .exists(|part| {
            Ok(matches!(part, Expr::OuterReferenceColumn(_, column) if !outer.has_column(column)))
        })
        .unwrap_or(true);
    foreign.then(|| "the subquery reads a column of a query above the NOT IN".to_string())
}

fn holds_subquery(expr: &Expr) -> bool {
    expr.exists(|part| {
        Ok(matches!(
            part,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::ScalarSubquery(_)
                | Expr::SetComparison(_)
        ))
    })
    .unwrap_or(true)
}

fn both_sides_not_null(in_subquery: &InSubquery, node: &LogicalPlan) -> bool {
    let set = in_subquery.subquery.subquery.as_ref();
    if set.schema().fields().len() != 1 {
        return false;
    }
    let value = Column::from(set.schema().qualified_field(0));
    key_not_null(&in_subquery.expr, node) && column_not_null(set, &value)
}

fn key_not_null(key: &Expr, node: &LogicalPlan) -> bool {
    let Expr::Column(column) = unalias(key) else {
        return false;
    };
    if let LogicalPlan::Join(join) = node
        && join.join_type != JoinType::Inner
    {
        return false;
    }
    node.inputs()
        .into_iter()
        .any(|input| input.schema().has_column(column) && column_not_null(input, column))
}

fn column_not_null(plan: &LogicalPlan, column: &Column) -> bool {
    let Ok(index) = plan.schema().index_of_column(column) else {
        return false;
    };
    match plan {
        LogicalPlan::TableScan(scan) => !scan.projected_schema.field(index).is_nullable(),
        LogicalPlan::Projection(projection) => match projection.expr.get(index).map(unalias) {
            Some(Expr::Column(inner)) => column_not_null(&projection.input, inner),
            _ => false,
        },
        LogicalPlan::SubqueryAlias(alias) => {
            let inner = Column::from(alias.input.schema().qualified_field(index));
            column_not_null(&alias.input, &inner)
        }
        LogicalPlan::Filter(Filter { input, .. })
        | LogicalPlan::Sort(Sort { input, .. })
        | LogicalPlan::Limit(Limit { input, .. })
        | LogicalPlan::Distinct(Distinct::All(input)) => column_not_null(input, column),
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => [&join.left, &join.right]
            .into_iter()
            .any(|side| side.schema().has_column(column) && column_not_null(side, column)),
        _ => false,
    }
}

fn unalias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => unalias(&alias.expr),
        other => other,
    }
}

fn stop_when(found: bool) -> TreeNodeRecursion {
    if found {
        TreeNodeRecursion::Stop
    } else {
        TreeNodeRecursion::Continue
    }
}

fn correlated_refusal(why: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "a correlated NOT IN (subquery) is refused: {why}. DataFusion's null-aware anti join \
         applies its NULL rules to the whole subquery, not to the rows the correlation selects, \
         and answers with wrong rows ({CORRELATED_CARD}); RePark rewrites it to Spark's \
         null-aware NOT EXISTS only as a whole WHERE or HAVING condition joined by AND, with one \
         key of an integer, decimal or string type and a subquery of projections and filters \
         over tables"
    ))
}

fn nested_refusal() -> DataFusionError {
    DataFusionError::Plan(format!(
        "NOT IN (subquery) is refused where it is not a whole WHERE or HAVING condition joined by \
         AND, unless RePark can show that the key and the subquery column are both NOT NULL \
         table columns. DataFusion answers it there with a two-valued mark join, which gives \
         true or false where Spark's answer is NULL ({NESTED_CARD})"
    ))
}
