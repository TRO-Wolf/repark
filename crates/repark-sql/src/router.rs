//! The ANSI statement router.

use std::borrow::Cow;

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::DataFrame;
use datafusion::sql::parser::Statement as DFStatement;
use datafusion::sql::sqlparser::ast::{CreateTable, Insert, ObjectType, Statement, TableObject};
use repark_core::EngineContext;
use repark_iceberg::catalog::session_tables::pinned_statement;
use repark_iceberg::write::insert_defaults;
use repark_iceberg::write::predicate_dml::subquery_where::refuse_dml_subquery_predicate;

use crate::{
    alter, create_table, guards, insert_arity, merge, ref_ddl, refusals, schema_ddl, sniff,
    time_travel, truncate,
};

/// The dialect handed to DataFusion's parser.
pub(crate) const PARSER_DIALECT: datafusion::config::Dialect = datafusion::config::Dialect::Generic;

/// Execute one ANSI SQL statement against an [`EngineContext`].
/// # Errors
/// A guard refusal, a parse or plan failure, or an iceberg or execution error from a handler.
pub async fn execute(cx: EngineContext<'_>, sql: &str) -> Result<DataFrame> {
    guards::run_text_guards(&cx, sql)?;

    // --- Pre-parse stage: productions stock sqlparser cannot reach.
    if let Some(refusal) = refusals::recognize_alter_table_execute(sql) {
        return Err(refusal);
    }
    if let Some(ddl) = ref_ddl::try_parse_ref_ddl(sql) {
        return ref_ddl::execute_ref_ddl(&cx, ddl?).await;
    }
    if let Some(ddl) = alter::try_parse_column_move(sql) {
        return alter::execute_column_move(&cx, ddl?).await;
    }
    if let Some(ddl) = alter::try_parse_nested_column_ddl(sql) {
        return alter::execute_nested_column_ddl(&cx, ddl?).await;
    }
    let sql = match crate::create_table::rewrite_nested_create_types(sql)? {
        Some(rewritten) => Cow::Owned(rewritten),
        None => Cow::Borrowed(sql),
    };
    let sql = match alter::rewrite_set_properties(&sql) {
        Some(rewritten) => Cow::Owned(rewritten),
        None => sql,
    };
    let sql = match repark_functions::cast_map::rewrite_map_casts(&sql) {
        Some(rewritten) => Cow::Owned(rewritten),
        None => sql,
    };
    // Release every relation registered by the rewrite after planning.
    let mut pinned = time_travel::PinnedViews::default();
    let mut lineage_pins = repark_core::LineagePins::default();
    let result = execute_time_travelled(&cx, &sql, &mut pinned, &mut lineage_pins).await;
    lineage_pins.release(cx.ctx);
    pinned.release(cx.ctx);
    result
}

/// Pin v3 lineage columns onto a temp provider when the statement names them.
async fn rewrite_lineage_sql<'a>(
    cx: &EngineContext<'_>,
    sql: Cow<'a, str>,
    lineage_pins: &mut repark_core::LineagePins,
) -> Result<Cow<'a, str>> {
    let dialect = datafusion::sql::sqlparser::dialect::GenericDialect {};
    match repark_core::prepare_lineage_sql(
        cx.ctx,
        cx.catalogs,
        sql.as_ref(),
        &dialect,
        lineage_pins,
    )
    .await?
    {
        Some(rewritten) => Ok(Cow::Owned(rewritten)),
        None => Ok(sql),
    }
}

/// Run the pipeline after the `FOR … AS OF` rewrite.
async fn execute_time_travelled(
    cx: &EngineContext<'_>,
    sql: &str,
    pinned: &mut time_travel::PinnedViews,
    lineage_pins: &mut repark_core::LineagePins,
) -> Result<DataFrame> {
    let sql = match time_travel::prepare_time_travel_sql(cx, sql, pinned).await? {
        Some(rewritten) => Cow::Owned(rewritten),
        None => Cow::Borrowed(sql),
    };
    let sql = rewrite_lineage_sql(cx, sql, lineage_pins).await?;
    let sql: &str = &sql;

    let statement = match cx.ctx.state().sql_to_statement(sql, &PARSER_DIALECT) {
        Ok(statement) => statement,
        Err(err) => {
            // G15: refuse type-position COLLATE before returning the generic parse error.
            guards::refuse_type_position_collation_in_sql(sql)?;
            return Err(sniff::upgrade_error(sql, err));
        }
    };
    repark_iceberg::write::statement_writes::refuse_wrapped_write(&statement)?;
    if let DFStatement::Reset(datafusion::sql::parser::ResetStatement::Variable(name)) = &statement
    {
        guards::refuse_collation_reset_variable(&name.to_string())?;
        return delegate(cx, sql, None, None).await;
    }
    let DFStatement::Statement(mut statement) = statement else {
        // DataFusion's parser extensions use the delegated plan path.
        return delegate(cx, sql, None, None).await;
    };
    refusals::refuse_dml_column_aliases(&statement)?;
    let rewrite = match insert_defaults::insert_target(&statement) {
        Some((catalog_name, ident)) => match cx.catalogs.get(&catalog_name) {
            Some(catalog) => {
                insert_defaults::rewrite_insert_markers(catalog, &ident, &mut statement).await?
            }
            None => insert_defaults::MarkerRewrite::unchanged(),
        },
        None => insert_defaults::MarkerRewrite::unchanged(),
    };
    let insert_columns = insert_defaults::insert_column_list(&statement);

    // G15 runs at parse altitude before statement-specific handling.
    guards::refuse_collation_in_statement(statement.as_ref())?;
    crate::declared_refuse::refuse_in_statement(statement.as_ref())?;

    match statement.as_ref() {
        Statement::CreateTable(create) => create_table_unless_raced(cx, create).await,
        Statement::CreateSchema {
            schema_name,
            if_not_exists,
            with,
            ..
        } => {
            schema_ddl::execute_create_schema(
                cx,
                schema_object_name(schema_name)?,
                *if_not_exists,
                with.as_ref(),
            )
            .await
        }
        Statement::Drop {
            object_type: ObjectType::Table,
            names,
            if_exists,
            ..
        } => schema_ddl::execute_drop_table(cx, names, *if_exists).await,
        Statement::Drop {
            object_type: ObjectType::Schema | ObjectType::Database,
            names,
            if_exists,
            ..
        } => schema_ddl::execute_drop_schema(cx, names, *if_exists).await,
        Statement::AlterTable(alter) => alter::execute_alter_table(cx, alter).await,
        Statement::Merge(merge) => merge::execute_merge(cx, merge).await,
        // --- INSERT OVERWRITE: PARTITION forms execute; whole-table stays Q9.
        Statement::Insert(insert) if insert.overwrite => {
            crate::insert_overwrite::execute_insert_overwrite(cx, insert).await
        }
        Statement::Insert(insert) => {
            execute_insert_routed(
                cx,
                insert,
                rewrite.rewritten.as_deref().unwrap_or(sql),
                insert_columns.as_deref(),
                rewrite.preloaded,
            )
            .await
        }
        Statement::Call(function) => Err(refusals::maintenance_call(&function.name.to_string())),
        Statement::Truncate(truncate) => truncate::execute_truncate(cx, truncate).await,
        // --- Delegated DML: allow-list first, then G3-E8 and async MoR/V3 valves.
        Statement::Delete(_) => execute_identity_or_delegate(cx, sql, statement.as_ref()).await,
        Statement::Update(_) => {
            if let Some(error) = crate::pg_insert::postgres_update_refusal(cx, statement.as_ref()) {
                return Err(error);
            }
            execute_update_routed(cx, sql, statement.as_ref()).await
        }
        _ => {
            delegate(
                cx,
                rewrite.rewritten.as_deref().unwrap_or(sql),
                insert_columns.as_deref(),
                rewrite.preloaded,
            )
            .await
        }
    }
}

async fn create_table_unless_raced(
    cx: &EngineContext<'_>,
    create: &CreateTable,
) -> Result<DataFrame> {
    match create_table::execute_create_table(cx, create).await {
        Err(error)
            if create.if_not_exists
                && create.query.is_none()
                && repark_iceberg::catalog::names_an_existing_object(&error) =>
        {
            cx.ctx.read_empty()
        }
        outcome => outcome,
    }
}

async fn execute_update_routed(
    cx: &EngineContext<'_>,
    sql: &str,
    statement: &Statement,
) -> Result<DataFrame> {
    refuse_dml_subquery_predicate(statement, true)?;
    guards::refuse_mor_multi_spec_dml(cx, statement).await?;
    crate::update_cast::refuse_incompatible_update_cast(cx, statement).await?;
    execute_identity_or_delegate(cx, sql, statement).await
}

async fn execute_insert_routed(
    cx: &EngineContext<'_>,
    insert: &Insert,
    rewritten: &str,
    listed: Option<&[String]>,
    preloaded: Option<iceberg::table::Table>,
) -> Result<DataFrame> {
    insert_arity::refuse_if_short_values(cx.catalogs, insert).await?;
    if let Some(frame) = crate::pg_insert::route_postgres_insert(cx, insert).await? {
        return Ok(frame);
    }
    if let Some(preloaded) = preloaded.as_ref() {
        repark_iceberg::write::refuse_encrypted_table(preloaded)?;
    } else if let TableObject::TableName(name) = &insert.table {
        guards::refuse_encrypted_write_target(cx, name).await?;
    }
    if let Some(frame) = crate::session_insert::try_execute_session_insert(
        cx,
        insert,
        rewritten,
        listed,
        preloaded.clone(),
    )
    .await?
    {
        Ok(frame)
    } else {
        delegate(cx, rewritten, listed, preloaded).await
    }
}

async fn execute_identity_or_delegate(
    cx: &EngineContext<'_>,
    sql: &str,
    statement: &Statement,
) -> Result<DataFrame> {
    guards::refuse_encrypted_dml_target(cx, statement).await?;
    if try_metadata_delete_door(cx, statement).await? {
        return cx.ctx.read_empty();
    }
    if let Some(allowed) = repark_iceberg::write::predicate_dml::try_allowed_delete_in(statement)? {
        return commit_identity_dml(cx, statement, allowed).await;
    }
    if let Some(allowed) = repark_iceberg::write::predicate_dml::try_allowed_update_in(statement)? {
        return commit_identity_dml(cx, statement, allowed).await;
    }
    if let Some(allowed) =
        repark_iceberg::write::predicate_dml::plain::try_allowed_plain_identity_or_update(
            statement,
        )?
        && cx.catalogs.get(&allowed.catalog_name).is_some()
    {
        let handle = schema_ddl::catalog_handle(cx.catalogs, &allowed.catalog_name)?;
        if !repark_iceberg::write::predicate_dml::plain::plain_identity_needs_fork(
            handle,
            &allowed.spec,
        )
        .await
        {
            return commit_identity_dml(cx, statement, allowed).await;
        }
    }
    refuse_dml_subquery_predicate(statement, true)?;
    guards::refuse_mor_multi_spec_dml(cx, statement).await?;
    delegate(cx, sql, None, None).await
}

async fn try_metadata_delete_door(cx: &EngineContext<'_>, statement: &Statement) -> Result<bool> {
    let Some(target) = repark_iceberg::write::meta_delete::try_meta_delete_target(statement)?
    else {
        return Ok(false);
    };
    if cx.catalogs.get(&target.catalog_name).is_none() {
        return Ok(false);
    }
    let handle = schema_ddl::catalog_handle(cx.catalogs, &target.catalog_name)?;
    let Some(plan) =
        repark_iceberg::write::meta_delete::plan_metadata_delete(handle, &target, false).await?
    else {
        return Ok(false);
    };
    guards::refuse_mor_multi_spec_dml(cx, statement).await?;
    repark_iceberg::write::meta_delete::commit_metadata_delete(handle, plan).await?;
    Ok(true)
}

async fn commit_identity_dml(
    cx: &EngineContext<'_>,
    statement: &Statement,
    mut allowed: repark_iceberg::write::predicate_dml::AllowedDeleteIn,
) -> Result<DataFrame> {
    allowed.spec.case_insensitive = false;
    guards::refuse_mor_multi_spec_dml(cx, statement).await?;
    let handle = schema_ddl::catalog_handle(cx.catalogs, &allowed.catalog_name)?;
    let statement =
        repark_iceberg::write::predicate_dml::execute_predicate_dml(cx.ctx, handle, &allowed.spec);
    pinned_statement(Some((handle, &allowed.spec.target)), statement).await?;
    cx.ctx.read_empty()
}

/// Plan with DataFusion, run the SEC-02 guard on the resulting plan, then execute.
async fn delegate(
    cx: &EngineContext<'_>,
    sql: &str,
    listed: Option<&[String]>,
    preloaded: Option<iceberg::table::Table>,
) -> Result<DataFrame> {
    let plan = delegate_plan(cx, sql, listed, preloaded).await?;
    repark_core::PreExecute::from_engine_context(cx)
        .execute(plan)
        .await
}

pub(crate) async fn delegate_plan(
    cx: &EngineContext<'_>,
    sql: &str,
    listed: Option<&[String]>,
    preloaded: Option<iceberg::table::Table>,
) -> Result<datafusion::logical_expr::LogicalPlan> {
    let belt = repark_core::PreExecute::from_engine_context(cx);
    let plan = match belt.plan(sql).await {
        Ok(plan) => plan,
        Err(err) => return Err(sniff::upgrade_error(sql, err)),
    };
    let analyzed = match &plan {
        datafusion::logical_expr::LogicalPlan::Analyze(analyze) => analyze.input.as_ref(),
        _ => &plan,
    };
    let target = insert_defaults::dml_target(analyzed)
        .and_then(|(name, ident)| cx.catalogs.get(&name).map(|catalog| (catalog, ident)));
    let plan = match target {
        Some((catalog, ident)) => {
            repark_iceberg::write::refuse_encrypted_write(catalog.as_ref(), &ident).await?;
            insert_defaults::fill_insert_plan(catalog, &ident, listed, plan, preloaded).await?
        }
        None => plan,
    };
    // Door-specific (SEC-02): the belt deliberately does not own the local-filesystem gate.
    guards::refuse_local_filesystem_plan(cx.ctx, cx.catalogs, &plan)?;
    belt.guard(&plan)?;
    Ok(plan)
}

/// Return the schema name, rejecting authorization forms that this engine cannot model.
fn schema_object_name(
    schema_name: &datafusion::sql::sqlparser::ast::SchemaName,
) -> Result<&datafusion::sql::sqlparser::ast::ObjectName> {
    use datafusion::sql::sqlparser::ast::SchemaName;
    match schema_name {
        SchemaName::Simple(name) => Ok(name),
        SchemaName::UnnamedAuthorization(_) | SchemaName::NamedAuthorization(_, _) => {
            Err(DataFusionError::NotImplemented(
                "CREATE SCHEMA … AUTHORIZATION is not supported — this engine has no schema \
                 ownership model"
                    .to_string(),
            ))
        }
    }
}

#[cfg(test)]
mod tests;
