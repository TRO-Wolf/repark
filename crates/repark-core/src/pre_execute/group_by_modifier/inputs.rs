use std::ops::ControlFlow;

use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, ObjectName, Query, Select, TableFactor, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::parser::Parser;

use super::{Rules, Shape, offset, standard, try_regroup};

mod resolve;

pub(crate) async fn regroup(
    ctx: &SessionContext,
    sql: &str,
    dialect_name: &str,
    spark_fold: Option<bool>,
) -> Result<Option<String>> {
    let (shape, candidates) = {
        let Some(dialect) = dialect_from_str(dialect_name) else {
            return Ok(None);
        };
        let state = ctx.state_ref();
        let state = state.read();
        match try_regroup(sql, dialect.as_ref(), Rules::of(&state)) {
            Err(shape @ (Shape::AliasKey | Shape::EqualKeys)) => {
                (shape, candidates(sql, dialect.as_ref()))
            }
            result => return result.map_err(Shape::refusal),
        }
    };
    let candidates = candidates.ok_or_else(|| shape.refusal())?;
    let check = |text: String| {
        let dialect = dialect_from_str(dialect_name).ok_or(shape)?;
        let state = ctx.state_ref();
        let state = state.read();
        try_regroup(&text, dialect.as_ref(), Rules::of(&state)).map(|result| result.or(Some(text)))
    };
    if shape == Shape::AliasKey
        && let Some(text) = qualify(ctx, sql, &candidates, spark_fold.unwrap_or(false)).await
    {
        match check(text) {
            Err(Shape::AliasKey) if spark_fold.is_some() => (),
            other => return other.map_err(Shape::refusal),
        }
    }
    let fold = spark_fold.ok_or_else(|| shape.refusal())?;
    let rewritten = resolve::rewrite(ctx, sql, dialect_name, fold, &candidates)
        .await
        .ok_or_else(|| shape.refusal())?;
    check(rewritten).map_err(Shape::refusal)
}

struct Candidate {
    table: ObjectName,
    qualifier: Ident,
    keys: Vec<Ident>,
}

impl Candidate {
    fn from_select(select: &Select) -> Option<Self> {
        let [source] = select.from.as_slice() else {
            return None;
        };
        let TableFactor::Table {
            name,
            alias,
            args: None,
            version: None,
            ..
        } = &source.relation
        else {
            return None;
        };
        if !source.joins.is_empty() || alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
            return None;
        }
        let qualifier = alias
            .as_ref()
            .map(|a| &a.name)
            .or_else(|| name.0.last()?.as_ident())?;
        let GroupByExpr::Expressions(elements, modifiers) = &select.group_by else {
            return None;
        };
        if modifiers.is_empty()
            && !elements
                .iter()
                .any(|e| matches!(e, Expr::GroupingSets(_) | Expr::Cube(_) | Expr::Rollup(_)))
        {
            return None;
        }
        let mut keys = Vec::new();
        for element in elements {
            match element {
                Expr::GroupingSets(sets) | Expr::Cube(sets) | Expr::Rollup(sets) => {
                    for key in sets.iter().flatten() {
                        if let Some((id, _)) = standard::alias_binding(key, &select.projection) {
                            keys.push(id.clone());
                        }
                    }
                }
                other => {
                    if let Some((id, _)) = standard::alias_binding(other, &select.projection) {
                        keys.push(id.clone());
                    }
                }
            }
        }
        Some(Self {
            table: name.clone(),
            qualifier: qualifier.clone(),
            keys,
        })
    }
}

#[derive(Default)]
struct Candidates(Vec<Candidate>);

impl Visitor for Candidates {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if query.with.is_some() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if let Some(candidate) = Candidate::from_select(select) {
            self.0.push(candidate);
        }
        ControlFlow::Continue(())
    }
}

fn candidates(sql: &str, dialect: &dyn Dialect) -> Option<Vec<Candidate>> {
    let statements = Parser::parse_sql(dialect, sql).ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    let mut candidates = Candidates::default();
    statement.visit(&mut candidates).continue_value()?;
    Some(candidates.0)
}

async fn qualify(
    ctx: &SessionContext,
    sql: &str,
    candidates: &[Candidate],
    case_insensitive: bool,
) -> Option<String> {
    let normalize = ctx
        .state_ref()
        .read()
        .config_options()
        .sql_parser
        .enable_ident_normalization;
    let lines: Vec<_> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(i, _)| i + 1))
        .collect();
    let mut edits = Vec::new();
    for candidate in candidates {
        let reference = object_name_to_table_reference(candidate.table.clone(), normalize).ok()?;
        let schema = ctx.table_provider(reference).await.ok()?.schema();
        for id in &candidate.keys {
            let mut matches = schema.fields().iter().filter(|f| {
                f.name() == &id.value
                    || (case_insensitive && f.name().eq_ignore_ascii_case(&id.value))
            });
            if matches.next().is_none() || matches.next().is_some() {
                continue;
            }
            let start = offset(sql, &lines, id.span.start)?;
            let end = offset(sql, &lines, id.span.end)?;
            if sql.get(start..end)? != id.to_string() {
                return None;
            }
            edits.push((start, format!("{}.", candidate.qualifier)));
        }
    }
    if edits.is_empty() {
        return None;
    }
    edits.sort_unstable();
    let mut qualified = sql.to_owned();
    for (at, prefix) in edits.into_iter().rev() {
        qualified.insert_str(at, &prefix);
    }
    Some(qualified)
}
