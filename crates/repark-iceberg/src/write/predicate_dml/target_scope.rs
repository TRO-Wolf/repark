use std::ops::ControlFlow;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::logical_expr::{Expr as PlanExpr, LogicalPlan};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{Expr, Ident, Query, SetExpr, TableFactor, Visit, Visitor};

use super::{PredicateDmlSpec, object_name_parts};

pub(super) fn rewrite_rebinds(expr: &Expr, target_parts: &[String], alias: &str) -> bool {
    let mut scopes = Scopes {
        target_parts,
        alias,
        aliased: target_parts.last().is_none_or(|table| table != alias),
        shadowed: Vec::new(),
    };
    expr.visit(&mut scopes).is_break()
}

pub(super) async fn identity_stream(
    ctx: &SessionContext,
    sql: &str,
    spec: &PredicateDmlSpec,
) -> Result<SendableRecordBatchStream> {
    let frame = ctx.sql(sql).await?;
    refuse_inner_alias_column(frame.logical_plan(), spec)?;
    frame.execute_stream().await
}

pub(super) fn refuse_inner_alias_column(plan: &LogicalPlan, spec: &PredicateDmlSpec) -> Result<()> {
    let mut found = false;
    plan.apply(|node| {
        node.apply_subqueries(|subquery| {
            subquery.apply_with_subqueries(|inner| {
                inner.apply_expressions(|expr| {
                    expr.apply(|part| {
                        found |= matches!(part, PlanExpr::Column(column)
                            if column.name.eq_ignore_ascii_case(&spec.target_alias));
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })
        })
    })?;
    if found {
        let update = spec.assignments.is_some();
        return Err(super::subquery_where::g3e8_refusal(
            update,
            spec.target.name(),
        ));
    }
    Ok(())
}

struct Scopes<'a> {
    target_parts: &'a [String],
    alias: &'a str,
    aliased: bool,
    shadowed: Vec<bool>,
}

fn names_alias(factor: &TableFactor, alias: &str) -> bool {
    match factor {
        TableFactor::Table {
            alias: Some(named), ..
        }
        | TableFactor::Derived {
            alias: Some(named), ..
        } => named.name.value.eq_ignore_ascii_case(alias),
        TableFactor::Table {
            name, alias: None, ..
        } => object_name_parts(name)
            .last()
            .is_none_or(|last| last.eq_ignore_ascii_case(alias)),
        _ => true,
    }
}

fn query_shadows(query: &Query, alias: &str) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return true;
    };
    select
        .from
        .iter()
        .any(|from| !from.joins.is_empty() || names_alias(&from.relation, alias))
}

fn names_target(idents: &[Ident], target_parts: &[String]) -> bool {
    idents.len() > target_parts.len()
        && target_parts
            .iter()
            .zip(idents)
            .all(|(part, ident)| part.eq_ignore_ascii_case(&ident.value))
}

impl Visitor for Scopes<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        self.shadowed
            .push(self.aliased || query_shadows(query, self.alias));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.shadowed.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && self.shadowed.contains(&true)
            && names_target(idents, self.target_parts)
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}
