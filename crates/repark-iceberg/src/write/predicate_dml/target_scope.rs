use std::ops::ControlFlow;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr as PlanExpr, LogicalPlan};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Expr, Ident, ObjectName, Query, SetExpr, Statement, TableFactor,
    TableWithJoins, Visit, Visitor,
};
use repark_common::spark_error;

use super::{
    PredicateDmlSpec, delete_target_and_alias, object_name_parts, update_target_and_alias,
};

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
    crate::write::outer_capture::captured_text_refusal(&ctx.state(), frame.logical_plan(), sql)
        .map_or(Ok(()), Err)?;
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

pub(crate) fn refuse_aliased_target_name(statement: &Statement) -> Result<()> {
    scan_aliased_target(statement, None)
}

pub(crate) fn refuse_aliased_target_suffix(statement: &Statement) -> Result<()> {
    let shortest = if matches!(statement, Statement::Update(_)) {
        2
    } else {
        1
    };
    scan_aliased_target(statement, Some(shortest))
}

fn scan_aliased_target(statement: &Statement, suffix: Option<usize>) -> Result<()> {
    let (name, alias, exprs, set_names) = match statement {
        Statement::Delete(delete) => {
            let Some((name, Some(alias))) = delete_target_and_alias(delete) else {
                return Ok(());
            };
            (
                name,
                alias,
                delete.selection.iter().collect::<Vec<_>>(),
                Vec::new(),
            )
        }
        Statement::Update(update) => {
            let Some((name, Some(alias))) = update_target_and_alias(update) else {
                return Ok(());
            };
            let mut exprs: Vec<&Expr> = update.selection.iter().collect();
            let mut set_names = Vec::new();
            for assignment in &update.assignments {
                exprs.push(&assignment.value);
                if let AssignmentTarget::ColumnName(column) = &assignment.target {
                    set_names.push(name_idents(column));
                }
            }
            (name, alias, exprs, set_names)
        }
        _ => return Ok(()),
    };
    let parts = object_name_parts(name);
    let mut scan = TargetName {
        table: parts.last().map(String::as_str).unwrap_or_default(),
        parts: &parts,
        alias: &alias,
        provided: Vec::new(),
        suffix,
    };
    for idents in &set_names {
        let qualifier = match suffix {
            Some(_) => scan.suffix_qualifier(idents, 1),
            None => scan.target_qualifier(idents),
        };
        if let Some(qualifier) = qualifier {
            return Err(unresolved(idents, qualifier, &alias));
        }
    }
    for expr in exprs {
        if let ControlFlow::Break((idents, qualifier)) = expr.visit(&mut scan) {
            return Err(unresolved(&idents, qualifier, &alias));
        }
    }
    Ok(())
}

fn name_idents(name: &ObjectName) -> Vec<Ident> {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().cloned())
        .collect()
}

fn quoted<'a>(parts: impl Iterator<Item = &'a str>) -> String {
    parts
        .map(|part| format!("`{part}`"))
        .collect::<Vec<_>>()
        .join(".")
}

fn unresolved(idents: &[Ident], qualifier: usize, alias: &str) -> DataFusionError {
    let column = quoted(idents.iter().map(|ident| ident.value.as_str()));
    let suggestion = quoted(
        std::iter::once(alias).chain(idents[qualifier..].iter().map(|ident| ident.value.as_str())),
    );
    DataFusionError::Plan(spark_error::message(
        spark_error::UNRESOLVED_COLUMN_WITH_SUGGESTION,
        &[
            ("columnName", column.as_str()),
            ("suggestions", suggestion.as_str()),
        ],
    ))
}

struct TargetName<'a> {
    table: &'a str,
    parts: &'a [String],
    alias: &'a str,
    provided: Vec<bool>,
    suffix: Option<usize>,
}

impl TargetName<'_> {
    fn target_qualifier(&self, idents: &[Ident]) -> Option<usize> {
        if let Some(shortest) = self.suffix {
            return self.suffix_qualifier(idents, shortest);
        }
        let named = self.parts.len() >= 2
            && idents.len() > self.parts.len()
            && idents
                .first()
                .is_some_and(|first| !first.value.eq_ignore_ascii_case(self.alias))
            && self
                .parts
                .iter()
                .zip(idents)
                .all(|(part, ident)| part.eq_ignore_ascii_case(&ident.value));
        named.then_some(self.parts.len())
    }

    fn suffix_qualifier(&self, idents: &[Ident], shortest: usize) -> Option<usize> {
        (0..self.parts.len())
            .map(|start| &self.parts[start..])
            .filter(|suffix| {
                suffix.len() >= shortest
                    && idents.len() > suffix.len()
                    && suffix
                        .iter()
                        .zip(idents)
                        .all(|(part, ident)| part.eq_ignore_ascii_case(&ident.value))
            })
            .map(<[String]>::len)
            .find(|&len| {
                len > 1
                    || idents
                        .first()
                        .is_some_and(|first| !first.value.eq_ignore_ascii_case(self.alias))
            })
    }

    fn provides(&self, from: &TableWithJoins) -> bool {
        std::iter::once(&from.relation)
            .chain(from.joins.iter().map(|join| &join.relation))
            .any(|factor| match factor {
                TableFactor::Table { name, alias, .. } => match alias {
                    Some(alias) => alias.name.value.eq_ignore_ascii_case(self.table),
                    None => object_name_parts(name)
                        .last()
                        .is_some_and(|last| last.eq_ignore_ascii_case(self.table)),
                },
                TableFactor::Derived { alias, .. } => alias
                    .as_ref()
                    .is_some_and(|alias| alias.name.value.eq_ignore_ascii_case(self.table)),
                _ => true,
            })
    }
}

impl Visitor for TargetName<'_> {
    type Break = (Vec<Ident>, usize);

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let provided = match query.body.as_ref() {
            SetExpr::Select(select) => select.from.iter().any(|from| self.provides(from)),
            _ => true,
        };
        self.provided.push(provided);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.provided.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && !self.provided.contains(&true)
            && let Some(qualifier) = self.target_qualifier(idents)
        {
            return ControlFlow::Break((idents.clone(), qualifier));
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests;
