//! Rewrite queries that name v3 lineage columns onto a temp provider that serves them.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    ExcludeSelectItem, Expr as SqlExpr, Ident, JoinConstraint, JoinOperator, ObjectName,
    ObjectNamePart, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement,
    TableAlias, TableFactor, VisitMut, VisitorMut, WildcardAdditionalOptions,
};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use iceberg::{NamespaceIdent, TableIdent};
use repark_iceberg::catalog::{
    LineageColumnsTableProvider, table_serves_row_lineage, user_field_names,
};

use crate::catalog_state::CatalogRegistry;
use crate::time_travel::next_temp_view_name;

const ROW_ID: &str = "_row_id";
const LAST_UPDATED: &str = "_last_updated_sequence_number";
const TIME_TRAVEL_TEMP_PREFIX: &str = "__repark_tt_";
const ANSI_TIME_TRAVEL_TEMP_PREFIX: &str = "__repark_ansi_tt_";

/// Names registered for one statement so the door can drop them after planning.
#[derive(Debug, Default)]
pub struct LineagePins {
    names: Vec<String>,
}

impl LineagePins {
    /// Record a temp-view name for later release.
    pub fn push(&mut self, name: String) {
        self.names.push(name);
    }

    /// Deregister every name this statement minted.
    pub fn release(&self, ctx: &SessionContext) {
        for name in &self.names {
            let _ = ctx.deregister_table(name.as_str());
        }
    }
}

/// Whether `sql` names `_row_id` or `_last_updated_sequence_number` as an identifier.
#[must_use]
pub fn sql_mentions_lineage_columns(sql: &str, dialect: &dyn Dialect) -> bool {
    let Ok(tokens) = Tokenizer::new(dialect, sql).tokenize() else {
        return false;
    };
    tokens.iter().any(|token| match token {
        Token::Word(word) => {
            canonical_lineage_token(&word.value, word.quote_style.is_some()).is_some()
        }
        _ => false,
    })
}

/// Pin v3 Iceberg FROM tables to a lineage-serving temp view when the query names those columns.
///
/// # Errors
/// Catalog load, composed-statement refusal, or temp-view registration fails.
pub async fn prepare_lineage_sql(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    sql: &str,
    dialect: &(dyn Dialect + Sync),
    pinned: &mut LineagePins,
) -> Result<Option<String>> {
    if !sql_mentions_lineage_columns(sql, dialect) {
        return Ok(None);
    }
    if sql_has_as_of_clause(sql, dialect) {
        return Err(refuse_composed("time-travel"));
    }
    let Ok(mut statements) = Parser::parse_sql(dialect, sql) else {
        return Ok(None);
    };
    if statements.len() != 1 {
        return Ok(None);
    }
    let statement = &mut statements[0];
    let targets = classify_tables(statement)?;
    if targets.is_empty() {
        return Ok(None);
    }
    let mut relations: Vec<Relation> = Vec::with_capacity(targets.len());
    for target in targets {
        if target.time_travel {
            let served = served_time_travel(ctx, &target.name).await?;
            relations.push(Relation::new(target, Some(served)));
            continue;
        }
        let known = relations
            .iter()
            .find(|relation| relation.original == target.name)
            .map(|relation| relation.served.clone());
        let served = match known {
            Some(served) => served,
            None => serve_lineage(ctx, catalogs, &target.name, pinned).await?,
        };
        relations.push(Relation::new(target, served));
    }
    if relations.iter().all(|relation| relation.served.is_none()) {
        return Ok(None);
    }
    refuse_shared_names(&relations)?;
    let mut visitor = RewriteLineage {
        relations,
        failure: None,
    };
    let _ = statement.visit(&mut visitor);
    match visitor.failure {
        Some(error) => Err(error),
        None => Ok(Some(statement.to_string())),
    }
}

async fn serve_lineage(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    name: &ObjectName,
    pinned: &mut LineagePins,
) -> Result<Option<Served>> {
    let Some((catalog_name, ident)) = resolve_table_ident(ctx, name) else {
        return Ok(None);
    };
    let Some(catalog) = catalogs.get(&catalog_name) else {
        return Ok(None);
    };
    let Ok(table) = catalog.load_table(&ident).await else {
        return Ok(None);
    };
    if !table_serves_row_lineage(&table) {
        return Ok(None);
    }
    let user_names = user_field_names(&table);
    let provider = LineageColumnsTableProvider::try_new(table)?;
    let temp_name = next_temp_view_name();
    let catalog = ctx.catalog("datafusion").ok_or_else(|| {
        DataFusionError::Plan(format!(
            "no session catalog `datafusion` for lineage temp view (have {:?})",
            ctx.catalog_names()
        ))
    })?;
    let schema = catalog.schema("public").ok_or_else(|| {
        DataFusionError::Plan("no schema `datafusion.public` for lineage temp view".to_string())
    })?;
    let _ = schema.deregister_table(&temp_name);
    pinned.push(format!("datafusion.public.{temp_name}"));
    schema
        .register_table(temp_name.clone(), Arc::new(provider))
        .map_err(|error| {
            DataFusionError::Plan(format!(
                "failed to register lineage temp view datafusion.public.{temp_name}: {error}"
            ))
        })?;
    Ok(Some(Served {
        replacement: ObjectName::from(vec![
            Ident::new("datafusion"),
            Ident::new("public"),
            Ident::new(temp_name),
        ]),
        user_names,
    }))
}

async fn served_time_travel(ctx: &SessionContext, name: &ObjectName) -> Result<Served> {
    let reference = object_name_values(name).join(".");
    let Ok(provider) = ctx.table_provider(reference.as_str()).await else {
        return Err(refuse_composed("time-travel"));
    };
    let schema = provider.schema();
    if schema.field_with_name(ROW_ID).is_err() {
        return Err(refuse_composed("time-travel"));
    }
    let user_names = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|field| field != ROW_ID && field != LAST_UPDATED)
        .collect();
    Ok(Served {
        replacement: name.clone(),
        user_names,
    })
}

fn refuse_composed(kind: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "[V3-ROWID-2] lineage projection over {kind} is not yet served; single-table reads are, \
         and joins of tables are"
    ))
}

fn sql_has_as_of_clause(sql: &str, dialect: &dyn Dialect) -> bool {
    let Ok(tokens) = Tokenizer::new(dialect, sql).tokenize() else {
        return false;
    };
    let words: Vec<&str> = tokens
        .iter()
        .filter_map(|token| match token {
            Token::Word(word) => Some(word.value.as_str()),
            _ => None,
        })
        .collect();
    words
        .windows(2)
        .any(|pair| pair[0].eq_ignore_ascii_case("AS") && pair[1].eq_ignore_ascii_case("OF"))
}

struct TableUse {
    name: ObjectName,
    alias: Option<Ident>,
    in_wildcard: bool,
    time_travel: bool,
}

#[derive(Clone)]
struct Served {
    replacement: ObjectName,
    user_names: Vec<String>,
}

struct Relation {
    original: ObjectName,
    alias: Ident,
    aliased: bool,
    in_wildcard: bool,
    served: Option<Served>,
}

impl Relation {
    fn new(table: TableUse, served: Option<Served>) -> Self {
        let aliased = table.alias.is_some();
        let alias = table
            .alias
            .or_else(|| last_ident(&table.name))
            .unwrap_or_else(|| Ident::new(ROW_ID));
        Self {
            original: table.name,
            alias,
            aliased,
            in_wildcard: table.in_wildcard,
            served,
        }
    }

    fn qualifier(&self) -> ObjectName {
        if self.aliased || self.served.is_some() {
            return ObjectName::from(vec![self.alias.clone()]);
        }
        self.original.clone()
    }
}

fn refuse_shared_names(relations: &[Relation]) -> Result<()> {
    for (index, relation) in relations.iter().enumerate() {
        let shared = relations[..index]
            .iter()
            .any(|other| ident_eq(&other.alias, &relation.alias.value));
        if shared {
            return Err(refuse_composed(
                "a join of two tables of one name, without an alias for each,",
            ));
        }
    }
    Ok(())
}

fn classify_tables(statement: &Statement) -> Result<Vec<TableUse>> {
    match statement {
        Statement::Query(query) => classify_query(query),
        Statement::Insert(insert) => match &insert.source {
            Some(query) => classify_query(query),
            None => Ok(Vec::new()),
        },
        _ => Ok(Vec::new()),
    }
}

fn classify_query(query: &Query) -> Result<Vec<TableUse>> {
    if query.with.is_some() {
        return Err(refuse_composed("CTEs"));
    }
    if query_wraps_lineage(query) {
        return Err(refuse_composed("subqueries"));
    }
    match query.body.as_ref() {
        SetExpr::Select(select) => classify_select(select),
        SetExpr::Query(inner) => classify_query(inner),
        SetExpr::SetOperation { .. } => Err(refuse_composed("subqueries")),
        _ => Ok(Vec::new()),
    }
}

fn classify_select(select: &Select) -> Result<Vec<TableUse>> {
    let mut tables = Vec::new();
    for from in &select.from {
        tables.push(classify_relation(&from.relation, true)?);
        for join in &from.joins {
            let in_wildcard = right_side_is_shown(&join.join_operator)?;
            tables.push(classify_relation(&join.relation, in_wildcard)?);
        }
    }
    Ok(tables)
}

fn right_side_is_shown(join: &JoinOperator) -> Result<bool> {
    let (constraint, shown) = match join {
        JoinOperator::Join(constraint)
        | JoinOperator::Inner(constraint)
        | JoinOperator::Left(constraint)
        | JoinOperator::LeftOuter(constraint)
        | JoinOperator::Right(constraint)
        | JoinOperator::RightOuter(constraint)
        | JoinOperator::FullOuter(constraint)
        | JoinOperator::CrossJoin(constraint) => (constraint, true),
        JoinOperator::Semi(constraint)
        | JoinOperator::LeftSemi(constraint)
        | JoinOperator::Anti(constraint)
        | JoinOperator::LeftAnti(constraint) => (constraint, false),
        _ => return Err(refuse_composed("this kind of join")),
    };
    match constraint {
        JoinConstraint::On(_) | JoinConstraint::None => Ok(shown),
        JoinConstraint::Using(_) | JoinConstraint::Natural => {
            Err(refuse_composed("USING and NATURAL joins"))
        }
    }
}

fn classify_relation(relation: &TableFactor, in_wildcard: bool) -> Result<TableUse> {
    match relation {
        TableFactor::Table {
            name,
            alias,
            args,
            version,
            ..
        } => {
            if args.is_some() {
                return Err(refuse_composed("subqueries"));
            }
            if version.is_some() {
                return Err(refuse_composed("time-travel"));
            }
            Ok(TableUse {
                name: name.clone(),
                alias: alias.as_ref().map(|table_alias| table_alias.name.clone()),
                in_wildcard,
                time_travel: is_time_travel_temp_name(name),
            })
        }
        TableFactor::NestedJoin { .. } => Err(refuse_composed("joins in parentheses")),
        _ => Err(refuse_composed("subqueries")),
    }
}

fn query_wraps_lineage(query: &Query) -> bool {
    let mut finder = SubqueryFinder { found: false };
    let mut cloned = query.clone();
    let _ = cloned.visit(&mut finder);
    finder.found
}

struct SubqueryFinder {
    found: bool,
}

impl VisitorMut for SubqueryFinder {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if matches!(table_factor, TableFactor::Derived { .. }) {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Self::Break> {
        match expr {
            SqlExpr::Subquery(_) | SqlExpr::Exists { .. } | SqlExpr::InSubquery { .. } => {
                self.found = true;
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

fn is_time_travel_temp_name(name: &ObjectName) -> bool {
    let Some(leaf) = last_ident(name) else {
        return false;
    };
    leaf.value.starts_with(TIME_TRAVEL_TEMP_PREFIX)
        || leaf.value.starts_with(ANSI_TIME_TRAVEL_TEMP_PREFIX)
}

fn last_ident(name: &ObjectName) -> Option<Ident> {
    name.0.last().and_then(ObjectNamePart::as_ident).cloned()
}

fn canonical_lineage_token(value: &str, quoted: bool) -> Option<&'static str> {
    if quoted {
        if value == ROW_ID {
            Some(ROW_ID)
        } else if value == LAST_UPDATED {
            Some(LAST_UPDATED)
        } else {
            None
        }
    } else if value.eq_ignore_ascii_case(ROW_ID) {
        Some(ROW_ID)
    } else if value.eq_ignore_ascii_case(LAST_UPDATED) {
        Some(LAST_UPDATED)
    } else {
        None
    }
}

fn canonical_lineage_ident(ident: &Ident) -> Option<&'static str> {
    canonical_lineage_token(&ident.value, ident.quote_style.is_some())
}

fn fold_lineage_ident(ident: &mut Ident) {
    if let Some(canonical) = canonical_lineage_ident(ident) {
        ident.value = canonical.to_string();
        ident.quote_style = None;
    }
}

struct RewriteLineage {
    relations: Vec<Relation>,
    failure: Option<DataFusionError>,
}

impl VisitorMut for RewriteLineage {
    type Break = std::convert::Infallible;

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, alias, .. } = table_factor
            && let Some(relation) = self
                .relations
                .iter()
                .find(|relation| relation.original == *name)
            && let Some(served) = &relation.served
        {
            if alias.is_none() {
                *alias = Some(TableAlias {
                    explicit: false,
                    name: relation.alias.clone(),
                    columns: Vec::new(),
                    at: None,
                });
            }
            *name = served.replacement.clone();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        match self.expanded(select) {
            Ok(projection) => select.projection = projection,
            Err(error) => self.failure = self.failure.take().or(Some(error)),
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Self::Break> {
        match expr {
            SqlExpr::Identifier(ident) => fold_lineage_ident(ident),
            SqlExpr::CompoundIdentifier(idents) => self.rewrite_compound(idents),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

impl RewriteLineage {
    fn expanded(&self, select: &Select) -> Result<Vec<SelectItem>> {
        let mut expanded = Vec::with_capacity(select.projection.len());
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(options) => {
                    for relation in self.relations.iter().filter(|each| each.in_wildcard) {
                        self.expand_relation(relation, options, false, &mut expanded)?;
                    }
                }
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) => match self.named(&name_idents(name)) {
                    Some(relation) if relation.served.is_some() => {
                        self.expand_relation(relation, options, true, &mut expanded)?;
                    }
                    _ => expanded.push(item.clone()),
                },
                other => expanded.push(other.clone()),
            }
        }
        Ok(expanded)
    }

    fn expand_relation(
        &self,
        relation: &Relation,
        options: &WildcardAdditionalOptions,
        qualified: bool,
        expanded: &mut Vec<SelectItem>,
    ) -> Result<()> {
        let hidden = hidden_names(options)?;
        let Some(served) = &relation.served else {
            if !hidden.is_empty() {
                return Err(refuse_composed("a wildcard with EXCEPT over a join"));
            }
            expanded.push(SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(relation.qualifier()),
                WildcardAdditionalOptions::default(),
            ));
            return Ok(());
        };
        if !hidden.is_empty() && self.relations.len() > 1 && !qualified {
            return Err(refuse_composed("a wildcard with EXCEPT over a join"));
        }
        if let Some(unknown) = hidden
            .iter()
            .find(|hidden| !served.user_names.iter().any(|name| ident_eq(hidden, name)))
        {
            return Err(DataFusionError::Plan(format!(
                "EXCEPT names the column `{}`, which the table does not have",
                unknown.value
            )));
        }
        for name in &served.user_names {
            if hidden.iter().any(|hidden| ident_eq(hidden, name)) {
                continue;
            }
            let column = Ident::new(name);
            expanded.push(SelectItem::UnnamedExpr(
                if qualified || self.relations.len() > 1 {
                    SqlExpr::CompoundIdentifier(vec![relation.alias.clone(), column])
                } else {
                    SqlExpr::Identifier(column)
                },
            ));
        }
        Ok(())
    }

    fn named(&self, qualifier: &[Ident]) -> Option<&Relation> {
        if let [only] = qualifier
            && let Some(relation) = self
                .relations
                .iter()
                .find(|relation| ident_eq(only, &relation.alias.value))
        {
            return Some(relation);
        }
        let alone = self.relations.len() == 1;
        let mut found = self
            .relations
            .iter()
            .filter(|relation| (alone || !relation.aliased) && ends_with(relation, qualifier));
        match (found.next(), found.next()) {
            (Some(relation), None) => Some(relation),
            _ => None,
        }
    }

    fn rewrite_compound(&self, idents: &mut Vec<Ident>) {
        let Some(last) = idents.last_mut() else {
            return;
        };
        fold_lineage_ident(last);
        let column = last.clone();
        let Some(relation) = self.named(&idents[..idents.len() - 1]) else {
            return;
        };
        if relation.served.is_some() {
            *idents = vec![relation.alias.clone(), column];
        }
    }
}

fn ends_with(relation: &Relation, qualifier: &[Ident]) -> bool {
    let parts = object_name_values(&relation.original);
    !qualifier.is_empty()
        && parts.len() >= qualifier.len()
        && parts[parts.len() - qualifier.len()..]
            .iter()
            .zip(qualifier)
            .all(|(part, ident)| ident_eq(ident, part))
}

fn hidden_names(options: &WildcardAdditionalOptions) -> Result<Vec<Ident>> {
    if options.opt_ilike.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
    {
        return Err(refuse_composed("a wildcard with this option"));
    }
    let mut hidden = Vec::new();
    if let Some(except) = &options.opt_except {
        hidden.push(except.first_element.clone());
        hidden.extend(except.additional_elements.iter().cloned());
    }
    match &options.opt_exclude {
        Some(ExcludeSelectItem::Single(name)) => hidden.extend(last_ident(name)),
        Some(ExcludeSelectItem::Multiple(names)) => {
            hidden.extend(names.iter().filter_map(last_ident));
        }
        None => {}
    }
    Ok(hidden)
}

fn name_idents(name: &ObjectName) -> Vec<Ident> {
    name.0
        .iter()
        .filter_map(ObjectNamePart::as_ident)
        .cloned()
        .collect()
}

fn object_name_values(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .collect()
}

fn ident_eq(ident: &Ident, other: &str) -> bool {
    if ident.quote_style.is_some() {
        ident.value == other
    } else {
        ident.value.eq_ignore_ascii_case(other)
    }
}

fn resolve_table_ident(ctx: &SessionContext, name: &ObjectName) -> Option<(String, TableIdent)> {
    let mut parts: Vec<String> = object_name_values(name);
    if parts.is_empty() {
        return None;
    }
    if parts.len() < 3 {
        let options = ctx.copied_config().options().catalog.clone();
        if parts.len() == 1 {
            parts.insert(0, options.default_schema);
        }
        parts.insert(0, options.default_catalog);
    }
    let namespace = NamespaceIdent::from_vec(parts[1..parts.len() - 1].to_vec()).ok()?;
    let table_leaf = parts[parts.len() - 1].clone();
    Some((parts[0].clone(), TableIdent::new(namespace, table_leaf)))
}
