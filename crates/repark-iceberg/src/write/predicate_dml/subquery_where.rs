use std::ops::ControlFlow;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::InSubquery;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{BinaryExpr, Expr as PlanExpr, LogicalPlan, Operator, Subquery};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    Delete, Expr, FromTable, ObjectName, Query, SelectItem, SetExpr, Statement, TableFactor,
    Update, Value, visit_expressions, visit_relations,
};

use super::plain::{allowed_delete_with, allowed_update_with, split_branch_parts};
use super::{
    AllowedDeleteIn, PredicateDmlSpec, delete_target_and_alias, expression_contains_subquery,
    object_name_parts, try_allowed_delete_in, try_allowed_update_in, update_target_and_alias,
};
use crate::write::merge::quote_ident;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Block {
    Open,
    KeysOnly,
    Shut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Seat {
    Valued,
    Monotone,
    Conjunct,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DmlSubqueryVerb {
    Delete,
    Update,
}

impl DmlSubqueryVerb {
    const fn verb(self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::Update => "UPDATE",
        }
    }

    const fn consequence(self) -> &'static str {
        match self {
            Self::Delete => "delete EVERY row of the table",
            Self::Update => "update EVERY row of the table",
        }
    }

    const fn merge_action(self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::Update => "UPDATE SET <assignments>",
        }
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn refuse_dml_subquery_predicate(
    statement: &Statement,
    identity_forms_execute: bool,
) -> Result<()> {
    let (verb, selection, target) = match statement {
        Statement::Delete(delete) => (
            DmlSubqueryVerb::Delete,
            delete.selection.as_ref(),
            delete_target(delete).map_or_else(|| "<table>".to_string(), ToString::to_string),
        ),
        Statement::Update(update) => (
            DmlSubqueryVerb::Update,
            update.selection.as_ref(),
            update_target(update).map_or_else(|| update.table.to_string(), ToString::to_string),
        ),
        _ => return Ok(()),
    };
    if identity_forms_execute
        && (try_allowed_delete_in(statement)?.is_some()
            || try_allowed_update_in(statement)?.is_some())
    {
        return Ok(());
    }
    let Some(selection) = selection else {
        return Ok(());
    };
    if !expression_contains_subquery(selection) {
        return Ok(());
    }
    Err(DataFusionError::Plan(dml_subquery_refusal_message(
        verb, &target,
    )))
}

#[allow(clippy::missing_errors_doc)]
pub fn try_allowed_subquery_where(statement: &Statement) -> Result<Option<AllowedDeleteIn>> {
    let (selection, target) = match statement {
        Statement::Delete(delete) => (delete.selection.as_ref(), delete_target_and_alias(delete)),
        Statement::Update(update)
            if !update
                .assignments
                .iter()
                .any(|assignment| expression_contains_subquery(&assignment.value)) =>
        {
            (update.selection.as_ref(), update_target_and_alias(update))
        }
        _ => return Ok(None),
    };
    let (Some(selection), Some((target, alias))) = (selection, target) else {
        return Ok(None);
    };
    let (parts, _) = split_branch_parts(&object_name_parts(target));
    if !expression_contains_subquery(selection)
        || !identity_answers(selection, &parts, alias.is_some())
    {
        return Ok(None);
    }
    match statement {
        Statement::Delete(_) => allowed_delete_with(statement, expression_contains_subquery),
        _ => allowed_update_with(statement, expression_contains_subquery),
    }
}

fn identity_answers(selection: &Expr, target: &[String], aliased: bool) -> bool {
    let declined = visit_expressions(selection, |expr| match expr {
        Expr::AnyOp { right, .. } | Expr::AllOp { right, .. }
            if matches!(right.as_ref(), Expr::Subquery(_)) =>
        {
            ControlFlow::Break(())
        }
        Expr::InSubquery { subquery, .. } if typed_literal(subquery) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    let full_name = visit_expressions(selection, |expr| match expr {
        Expr::CompoundIdentifier(idents)
            if idents.len() > target.len()
                && target
                    .iter()
                    .zip(idents)
                    .all(|(part, ident)| part.eq_ignore_ascii_case(&ident.value)) =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    });
    let reads_target = visit_relations(selection, |relation| {
        match object_name_parts(relation).last().zip(target.last()) {
            Some((read, table)) if read.eq_ignore_ascii_case(table) => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    });
    declined.is_continue() && !(full_name.is_break() && (aliased || reads_target.is_break()))
}

fn typed_literal(query: &Query) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let [SelectItem::UnnamedExpr(item @ Expr::Value(value))] = select.projection.as_slice() else {
        return false;
    };
    matches!(
        value.value,
        Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)
    ) && query.to_string() == format!("SELECT {item}")
}

pub async fn identity_matches_spark(
    ctx: &SessionContext,
    catalog_name: &str,
    spec: &PredicateDmlSpec,
) -> bool {
    let target: Vec<String> = [catalog_name]
        .into_iter()
        .chain(spec.target.namespace().iter().map(String::as_str))
        .chain([spec.target.name()])
        .map(quote_ident)
        .collect();
    let sql = format!(
        "SELECT 1 FROM {} AS {} WHERE {}",
        target.join("."),
        quote_ident(&spec.target_alias),
        spec.selection_sql
    );
    let Ok(frame) = ctx.sql(&sql).await else {
        return true;
    };
    let mut answers = true;
    let _ = frame.logical_plan().apply_with_subqueries(|node| {
        let seat = if matches!(node, LogicalPlan::Filter(_)) {
            Seat::Conjunct
        } else {
            Seat::Valued
        };
        node.apply_expressions(|expr| {
            answers &= !expr.is_volatile() && seated(expr, seat);
            expr.apply(|found| {
                if let Some((subquery, scalar)) = subquery_of(found) {
                    answers &= decorrelates(&subquery.subquery, scalar, Block::Open);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    });
    answers
}

fn seated(expr: &PlanExpr, seat: Seat) -> bool {
    match expr {
        PlanExpr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::And | Operator::Or),
            right,
        }) => {
            let below = if *op == Operator::And {
                seat
            } else {
                seat.min(Seat::Monotone)
            };
            seated(left, below) && seated(right, below)
        }
        PlanExpr::InSubquery(InSubquery { expr, negated, .. }) => {
            seat >= if *negated {
                Seat::Conjunct
            } else {
                Seat::Monotone
            } && seated(expr, Seat::Valued)
        }
        PlanExpr::Not(inner)
            if seat == Seat::Conjunct
                && matches!(inner.as_ref(), PlanExpr::InSubquery(found) if !found.negated) =>
        {
            seated(inner, seat)
        }
        _ => !expr
            .exists(|found| Ok(matches!(found, PlanExpr::InSubquery(_))))
            .unwrap_or(true),
    }
}

fn subquery_of(expr: &PlanExpr) -> Option<(&Subquery, bool)> {
    match expr {
        PlanExpr::Exists(exists) => Some((&exists.subquery, false)),
        PlanExpr::InSubquery(in_subquery) => Some((&in_subquery.subquery, false)),
        PlanExpr::ScalarSubquery(subquery) => Some((subquery, true)),
        _ => None,
    }
}

fn decorrelates(plan: &LogicalPlan, scalar: bool, block: Block) -> bool {
    let mut outer = false;
    let mut nested = false;
    let _ = plan.apply_expressions(|expr| {
        outer |= expr.contains_outer();
        expr.apply(|found| {
            nested |= subquery_of(found).is_some_and(|(sub, _)| !sub.outer_ref_columns.is_empty());
            Ok(TreeNodeRecursion::Continue)
        })
    });
    if nested || (outer && !pulls_up(plan, block)) {
        return false;
    }
    let below = match plan {
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Filter(_) => {
            block
        }
        LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() && !scalar => {
            Block::Shut
        }
        LogicalPlan::Aggregate(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Sort(_) => block.max(Block::KeysOnly),
        _ => Block::Shut,
    };
    plan.inputs()
        .into_iter()
        .all(|input| decorrelates(input, scalar, below))
}

fn pulls_up(plan: &LogicalPlan, block: Block) -> bool {
    let LogicalPlan::Filter(filter) = plan else {
        return false;
    };
    match block {
        Block::Open => !matches!(filter.input.as_ref(), LogicalPlan::Aggregate(_)),
        Block::KeysOnly => split_conjunction(&filter.predicate)
            .into_iter()
            .all(|conjunct| {
                !conjunct.contains_outer()
                    || conjunct.column_refs().is_empty()
                    || key_equality(conjunct)
            }),
        Block::Shut => false,
    }
}

fn key_equality(expr: &PlanExpr) -> bool {
    let PlanExpr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = expr
    else {
        return false;
    };
    let outer_only = |side: &PlanExpr| side.contains_outer() && side.column_refs().is_empty();
    (matches!(left.as_ref(), PlanExpr::Column(_)) && outer_only(right))
        || (matches!(right.as_ref(), PlanExpr::Column(_)) && outer_only(left))
}

fn delete_target(delete: &Delete) -> Option<&ObjectName> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    match &tables.first()?.relation {
        TableFactor::Table { name, .. } => Some(name),
        _ => None,
    }
}

fn update_target(update: &Update) -> Option<&ObjectName> {
    match &update.table.relation {
        TableFactor::Table { name, .. } => Some(name),
        _ => None,
    }
}

fn dml_subquery_refusal_message(verb: DmlSubqueryVerb, table: &str) -> String {
    format!(
        "{verb_name} with a subquery in its WHERE clause is refused on `{table}`: subquery \
         predicates are silently mis-executed today — DataFusion's DML planner decorrelates \
         IN / NOT IN / EXISTS / ANY / ALL / correlated predicates into a semi-join and then \
         recovers NO filter for the Iceberg writer, so this statement would \
         {consequence} instead of only the matching ones (defect G3-E8, silent data loss). \
         Rewrite it as `MERGE INTO {table} AS target USING (<the subquery>) AS source \
         ON <join keys> WHEN MATCHED THEN {action}` — the RePark-owned MERGE executor never \
         crosses that seam, and it is the dbt adapter's proven vehicle. Support returns when the \
         underlying fix lands; non-subquery {verb_name} predicates are unaffected.",
        verb_name = verb.verb(),
        consequence = verb.consequence(),
        action = verb.merge_action(),
    )
}
