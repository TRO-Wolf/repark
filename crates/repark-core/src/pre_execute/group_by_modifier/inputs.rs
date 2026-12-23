use std::ops::ControlFlow;

use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, ObjectName, Query, Select, TableFactor, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::parser::Parser;

use super::{Location, Rules, Shape, offset, standard, try_regroup};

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
                (shape, collect_candidates(sql, dialect.as_ref()))
            }
            result => return result.map_err(Shape::refusal),
        }
    };
    let candidates = candidates.ok_or_else(|| shape.refusal())?;
    let check = |text: String, verified: &[Location]| {
        let dialect = dialect_from_str(dialect_name).ok_or(shape)?;
        let state = ctx.state_ref();
        let state = state.read();
        let rules = Rules {
            verified,
            ..Rules::of(&state)
        };
        try_regroup(&text, dialect.as_ref(), rules).map(|result| result.or(Some(text)))
    };
    if shape == Shape::AliasKey {
        let qualified = qualify(ctx, sql, &candidates.tables, spark_fold.unwrap_or(false)).await;
        let text = qualified.as_deref().unwrap_or(sql);
        let verified = if qualified.is_some() {
            let checked = dialect_from_str(dialect_name)
                .and_then(|dialect| collect_candidates(text, dialect.as_ref()))
                .ok_or_else(|| shape.refusal())?;
            checked.verify(ctx).await
        } else {
            candidates.verify(ctx).await
        };
        match check(text.to_owned(), &verified) {
            Err(Shape::AliasKey) if spark_fold.is_some() => (),
            other => return other.map_err(Shape::refusal),
        }
    }
    let fold = spark_fold.ok_or_else(|| shape.refusal())?;
    let rewritten = resolve::rewrite(ctx, sql, dialect_name, fold, &candidates.tables)
        .await
        .ok_or_else(|| shape.refusal())?;
    check(rewritten, &[]).map_err(Shape::refusal)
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
        let keys = standard::alias_references(select, false).0;
        if modifiers.is_empty()
            && keys.is_empty()
            && !elements
                .iter()
                .any(|e| matches!(e, Expr::GroupingSets(_) | Expr::Cube(_) | Expr::Rollup(_)))
        {
            return None;
        }
        Some(Self {
            table: name.clone(),
            qualifier: qualifier.clone(),
            keys,
        })
    }
}

#[derive(Default)]
struct Candidates {
    tables: Vec<Candidate>,
    inputs: Vec<(Location, String)>,
}

impl Candidates {
    async fn verify(&self, ctx: &SessionContext) -> Vec<Location> {
        let mut verified = Vec::new();
        let state = ctx.state();
        for (at, query) in &self.inputs {
            if state.create_logical_plan(query).await.is_ok() {
                verified.push(*at);
            }
        }
        verified
    }
}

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
            self.tables.push(candidate);
        }
        let (_, inputs) = standard::alias_references(select, false);
        if !inputs.is_empty() && !select.from.is_empty() {
            let from = select
                .from
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            for (at, expr) in inputs {
                self.inputs.push((at, format!("SELECT {expr} FROM {from}")));
            }
        }
        ControlFlow::Continue(())
    }
}

fn collect_candidates(sql: &str, dialect: &dyn Dialect) -> Option<Candidates> {
    let statements = Parser::parse_sql(dialect, sql).ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    let mut candidates = Candidates::default();
    statement.visit(&mut candidates).continue_value()?;
    Some(candidates)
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
    edits.dedup();
    let mut qualified = sql.to_owned();
    for (at, prefix) in edits.into_iter().rev() {
        qualified.insert_str(at, &prefix);
    }
    Some(qualified)
}
