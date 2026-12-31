//! CTAS staged create/replace, service-managed writes, and create-clause refusal helpers.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::sqlparser::ast::{CreateTable, CreateTableOptions, SqlOption};
use iceberg::io::FileIO;
use iceberg::spec::UnboundPartitionSpec;
use iceberg::transaction::{ApplyTransactionAction, StagedTableTransaction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use repark_iceberg::write::void_store::arrow_schema_to_iceberg_with_unknown;

use repark_common::names::{column_already_exists, folded_duplicate};
use repark_core::{CatalogRegistry, LocationPolicy};

use crate::catalog_ops::{
    catalog_handle, iceberg_err, name_parts, namespace_schema_name, reject_path_escape_ident,
    reregister, table_or_view_already_exists,
};
use crate::normalize::{
    PartitionFieldSpec, PartitionedByElement, build_partition_spec, build_transform_field,
    create_clauses::CreateClauses, property_value,
};
use crate::spark_ast;

/// A `CREATE TABLE … AS SELECT` resolved to a three-part `catalog.namespace.table` target.
pub(crate) struct Ctas {
    catalog: String,
    namespace: NamespaceIdent,
    table: String,
    /// The original three-part name, rendered for the `INSERT INTO` target.
    full_name: String,
    /// The `SELECT …` re-rendered to SQL.
    query_sql: String,
    if_not_exists: bool,
    or_replace: bool,
    /// `TBLPROPERTIES (...)` (e.g.
    properties: HashMap<String, String>,
    location: Option<String>,
    /// Requested `TBLPROPERTIES ('format-version' = …)`, consumed at execute (session opt-in).
    format_version: Option<String>,
    /// The `PARTITIONED BY` fields, in clause order — identity columns and non-identity transforms.
    partition_fields: Vec<PartitionFieldSpec>,
}

/// Build a [`Ctas`] from a parsed statement and token-extracted partitioning.
pub(crate) fn build_ctas(
    catalogs: &CatalogRegistry,
    create: &CreateTable,
    partitioning: &[PartitionedByElement],
    clauses: &CreateClauses,
) -> Result<Ctas> {
    let query = create.query.as_ref().ok_or_else(|| {
        DataFusionError::Plan("build_ctas requires a CTAS (query must be Some)".into())
    })?;
    // TEMPORARY, EXTERNAL, TRANSIENT, and VOLATILE CTAS must not silently create durable tables.
    if create.temporary {
        return Err(DataFusionError::NotImplemented(
            "CREATE TEMPORARY TABLE … AS SELECT is not supported for Iceberg tables yet — omit \
             TEMPORARY for a durable catalog table, or use a temp view (CREATE TEMP VIEW)"
                .into(),
        ));
    }
    if create.external {
        return Err(DataFusionError::NotImplemented(
            "CREATE EXTERNAL TABLE … AS SELECT is not supported for Iceberg CTAS yet".into(),
        ));
    }
    if create.transient || create.volatile {
        return Err(DataFusionError::NotImplemented(
            "CREATE TRANSIENT/VOLATILE TABLE … AS SELECT is not supported for Iceberg CTAS yet"
                .into(),
        ));
    }
    refuse_unsupported_create_table_clauses(create, "CTAS")?;
    // Explicit CTAS column lists fail before partition validation, matching Spark's parse contract.
    if !create.columns.is_empty() {
        let statement = if create.or_replace {
            "Replace Table As Select (RTAS)"
        } else {
            "Create Table As Select (CTAS)"
        };
        return Err(DataFusionError::Plan(format!(
            "Schema may not be specified in a {statement} statement"
        )));
    }
    crate::create_table::typed_partition_columns(partitioning)?;
    let mut partition_fields = Vec::with_capacity(partitioning.len());
    for element in partitioning {
        match element {
            PartitionedByElement::Identity(column) => {
                partition_fields.push(PartitionFieldSpec::Identity(column.clone()));
            }
            PartitionedByElement::Transform { name, args } => {
                partition_fields.push(build_transform_field(name, args)?);
            }
            PartitionedByElement::Typed(column) => {
                let column = &column.name.value;
                return Err(DataFusionError::Plan(format!(
                    "Partition column types may not be specified in Create Table As Select \
                     (CTAS): partition column `{column}` carries a data type. Reference an \
                     output column of the SELECT instead, e.g. PARTITIONED BY ({column})"
                )));
            }
            PartitionedByElement::Nested(path) => {
                return Err(DataFusionError::NotImplemented(format!(
                    "CTAS PARTITIONED BY nested-field reference `{path}` is not supported yet — \
                     partition by a top-level output column of the SELECT (v1)"
                )));
            }
        }
    }
    let parts = crate::use_ddl::complete_name(catalogs, &name_parts(&create.name))?;
    let [catalog, namespace, table] = parts.as_slice() else {
        return Err(DataFusionError::Plan(format!(
            "CTAS target must be a three-part `catalog.namespace.table` name, got `{}`",
            create.name
        )));
    };

    let mut properties = HashMap::new();
    if let CreateTableOptions::TableProperties(options) = &create.table_options {
        for option in options {
            if let SqlOption::KeyValue { key, value } = option {
                properties.insert(key.value.clone(), property_value(value));
            }
        }
    }
    crate::create_table::refuse_reserved_owner_property(&properties)?;
    // Reserved Iceberg key — consumed here, applied as `TableCreation.format_version` at execute.
    let format_version = properties.remove("format-version");
    if let Some(comment) = clauses.comment.clone() {
        properties.insert("comment".to_string(), comment);
    }

    Ok(Ctas {
        catalog: catalog.clone(),
        namespace: NamespaceIdent::new(namespace.clone()),
        table: table.clone(),
        full_name: create.name.to_string(),
        query_sql: query.to_string(),
        if_not_exists: create.if_not_exists,
        or_replace: create.or_replace,
        properties,
        location: clauses.location.clone(),
        partition_fields,
        format_version,
    })
}

async fn refuse_not_in_subquery_before_create(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    query_sql: &str,
) -> Result<()> {
    let lower = query_sql.to_ascii_lowercase();
    if !lower.contains("not") || lower.matches("select").count() < 2 {
        return Ok(());
    }
    let Ok(query) = spark_ast::execute_passthrough(ctx, catalogs, query_sql).await else {
        return Ok(());
    };
    match ctx.state().optimize(query.logical_plan()) {
        Err(error) if repark_core::is_not_in_subquery_refusal(&error) => Err(error),
        _ => Ok(()),
    }
}

/// Resolve the target, derive schema, stream rows into a staged transaction, and publish once.
pub(crate) async fn execute_ctas(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    mut ctas: Ctas,
    options: &crate::write_options::StatementWriteOptions,
) -> Result<DataFrame> {
    let mut lineage_pins = repark_core::LineagePins::default();
    let dialect = datafusion::sql::sqlparser::dialect::DatabricksDialect {};
    let result = match repark_core::prepare_lineage_sql(
        ctx,
        catalogs,
        &ctas.query_sql,
        &dialect,
        &mut lineage_pins,
    )
    .await
    {
        Ok(rewritten) => {
            if let Some(query) = rewritten {
                ctas.query_sql = query;
            }
            Box::pin(execute_ctas_query(ctx, catalogs, ctas, options)).await
        }
        Err(error) => Err(error),
    };
    lineage_pins.release(ctx);
    result
}

#[allow(clippy::too_many_lines)]
async fn execute_ctas_query(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    mut ctas: Ctas,
    options: &crate::write_options::StatementWriteOptions,
) -> Result<DataFrame> {
    if ctas.or_replace {
        crate::write_options::refuse_invalid_isolation(options)?;
    }
    // Use catalog_handle so postgres (read-only) targets get P11, not a bare "unknown catalog".
    let catalog = catalog_handle(catalogs, &ctas.catalog)?;
    let table_ident = TableIdent::new(ctas.namespace.clone(), ctas.table.clone());

    let existed = catalog
        .table_exists(&table_ident)
        .await
        .map_err(iceberg_err)?;
    if existed {
        if ctas.if_not_exists {
            return ctx.read_empty();
        } else if !ctas.or_replace {
            return Err(table_or_view_already_exists(
                &ctas.catalog,
                ctas.namespace.to_string().as_str(),
                &ctas.table,
            ));
        }
    }

    check_custom_location(
        ctas.location.as_deref(),
        existed,
        catalogs.location_policy(&ctas.catalog) == Some(LocationPolicy::ServiceManagedLocation),
        "CTAS",
    )?;
    if let Some(query) = crate::normalize::regrouped(ctx, &ctas.query_sql).await? {
        ctas.query_sql = query;
    }
    refuse_not_in_subquery_before_create(ctx, catalogs, &ctas.query_sql).await?;
    // Resolve locations before the SELECT.
    let mode = if existed {
        CtasMode::Replace
    } else if catalogs.location_policy(&ctas.catalog)
        == Some(LocationPolicy::ServiceManagedLocation)
    {
        validate_service_managed_target(catalog.as_ref(), &ctas).await?;
        CtasMode::ServiceManagedCreate
    } else {
        CtasMode::StagedCreate(resolve_create_plan(catalog.as_ref(), catalogs, &ctas).await?)
    };

    // Analyze the SELECT before writing so schema, partitioning, and rows share Spark semantics.
    let query = spark_ast::execute_ctas_query(ctx, catalogs, &ctas.query_sql, options).await?;
    if matches!(mode, CtasMode::Replace) {
        crate::insert_overwrite::const_cast::refuse_constant_cast(
            ctx,
            catalogs,
            &ctas.query_sql,
            crate::insert_overwrite::const_cast::Door::SaveAsTable,
            options,
        )
        .await?;
    }
    // Re-analyze to a fixpoint.
    let analyzed_plan =
        repark_functions::analyze_eagerly(&ctx.state(), query.logical_plan().clone())?;
    let query = ctx.execute_logical_plan(analyzed_plan).await?;
    let arrow_schema = Arc::new(query.schema().as_arrow().clone());
    if crate::spark_door_case_insensitive(ctx.state().config().options()) {
        let names = arrow_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if let Some(twin) = folded_duplicate(&names) {
            return Err(DataFusionError::Plan(column_already_exists(&twin)));
        }
    }
    repark_core::refuse_iceberg_create_of_tightened_plan(query.logical_plan())
        .map_err(|error| DataFusionError::Plan(error.to_string()))?;
    repark_core::refuse_iceberg_create_of_tightened_schema(arrow_schema.as_ref())
        .map_err(|error| DataFusionError::Plan(error.to_string()))?;
    let derived_schema = repark_core::relax_schema_to_nullable(arrow_schema.as_ref());
    let iceberg_schema =
        arrow_schema_to_iceberg_with_unknown(&derived_schema).map_err(iceberg_err)?;
    let existing = match mode {
        CtasMode::Replace => Some(
            catalog
                .load_table(&table_ident)
                .await
                .map_err(iceberg_err)?,
        ),
        _ => None,
    };
    let partition_spec = build_partition_spec(
        &iceberg_schema,
        &ctas.partition_fields,
        crate::spark_door_case_insensitive(ctx.state().config().options()),
    )?;
    let format_version =
        crate::create_table::iceberg_create_format_version(ctx, ctas.format_version.as_deref())?;

    if matches!(mode, CtasMode::ServiceManagedCreate) {
        return execute_ctas_service_managed(
            ctx,
            catalogs,
            catalog,
            &ctas,
            table_ident,
            iceberg_schema,
            partition_spec,
            format_version,
            query,
            options,
        )
        .await;
    }
    let mut local_create = None;
    let (staged, replace_base) = if let CtasMode::StagedCreate(plan) = mode {
        // Create: location + FileIO were resolved above the SELECT (ADV-3).
        let mut properties = catalogs.table_creation_properties(&ctas.catalog, &ctas.properties);
        crate::create_table::stamp_owner(ctx, &mut properties);
        repark_iceberg::write::refuse_encrypted_properties(&properties, &table_ident)?;
        if !properties.contains_key("write.metadata.path") {
            local_create = reserve_local_create(catalogs, &ctas, &plan.location).await;
        }
        let creation = TableCreation::builder()
            .name(ctas.table.clone())
            .location(plan.location)
            .schema(iceberg_schema)
            .partition_spec_opt(partition_spec)
            .format_version(format_version)
            .properties(properties)
            .build();
        let staged = match repark_iceberg::catalog::begin_staged_create(
            plan.file_io,
            table_ident.clone(),
            creation,
        )
        .await
        {
            Ok(staged) => staged.with_replace_write(ctas.or_replace),
            Err(error) => {
                discard_local_create(local_create).await;
                return Err(iceberg_err(error));
            }
        };
        (staged, None)
    } else {
        let existing = existing.ok_or_else(|| {
            DataFusionError::Internal("replace mode without a loaded table".to_string())
        })?;
        let replace_base = existing.metadata_location().map(str::to_string);
        let mut properties = catalogs.table_creation_properties(&ctas.catalog, &ctas.properties);
        crate::create_table::stamp_requested_format_version(
            &mut properties,
            ctas.format_version.as_deref(),
            format_version,
        );
        crate::create_table::stamp_owner(ctx, &mut properties);
        repark_iceberg::write::refuse_encrypted_properties(&properties, &table_ident)?;
        repark_iceberg::write::refuse_encrypted_table(&existing)?;
        let creation = TableCreation::builder()
            .name(ctas.table.clone())
            .schema(iceberg_schema)
            .partition_spec_opt(partition_spec)
            .format_version(format_version)
            .properties(properties)
            .build();
        let staged = StagedTableTransaction::begin_replace(&existing, creation)
            .await
            .map_err(iceberg_err)?
            .with_replace_write(ctas.or_replace);
        (staged, replace_base)
    };

    // STREAM the SELECT into the staged table (WG-2 bounded memory).
    finish_ctas_staged_commit(
        ctx,
        catalog,
        staged,
        replace_base,
        query,
        options,
        ctas.or_replace,
        local_create,
        catalogs.is_path_based(&ctas.catalog),
    )
    .await?;

    let namespace = namespace_schema_name(&ctas.namespace);
    reregister(ctx, catalog.clone(), &ctas.catalog, &namespace).await?;
    ctx.read_empty()
}

struct LocalCreate {
    root: PathBuf,
    created_root: bool,
    created_metadata: bool,
}

async fn reserve_local_create(
    catalogs: &CatalogRegistry,
    ctas: &Ctas,
    location: &str,
) -> Option<LocalCreate> {
    let mut root = catalogs.warehouse_layout_root(&ctas.catalog)?;
    if ctas.location.is_some() || !root.is_absolute() {
        return None;
    }
    for part in ctas.namespace.as_ref() {
        root.push(part);
    }
    root.push(&ctas.table);
    if root != std::path::Path::new(location) {
        return None;
    }
    tokio::fs::create_dir_all(root.parent()?).await.ok()?;
    let created_root = match tokio::fs::create_dir(&root).await {
        Ok(()) => true,
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && tokio::fs::symlink_metadata(&root).await.ok()?.is_dir() =>
        {
            false
        }
        Err(_) => return None,
    };
    let metadata = root.join("metadata");
    let created_metadata = match tokio::fs::create_dir(&metadata).await {
        Ok(()) => true,
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && tokio::fs::symlink_metadata(&metadata).await.ok()?.is_dir() =>
        {
            false
        }
        Err(_) => return None,
    };
    Some(LocalCreate {
        root,
        created_root,
        created_metadata,
    })
}

async fn discard_local_create(local_create: Option<LocalCreate>) {
    if let Some(LocalCreate {
        root,
        created_root,
        created_metadata: true,
    }) = local_create
        && tokio::fs::symlink_metadata(&root)
            .await
            .is_ok_and(|meta| meta.is_dir())
        && tokio::fs::remove_dir(root.join("metadata")).await.is_ok()
        && created_root
    {
        let _ = tokio::fs::remove_dir(root).await;
    }
}

enum CtasCommit {
    Staged(Vec<iceberg::spec::DataFile>),
    Applied(Box<iceberg::table::Table>, Vec<String>),
}

async fn prepare_ctas_commit(
    ctx: &SessionContext,
    staged: &StagedTableTransaction,
    query: DataFrame,
    options: &crate::write_options::StatementWriteOptions,
    replace_write: bool,
    path_based: bool,
) -> Result<CtasCommit> {
    let session = repark_iceberg::write::session_write_conf_from_ctx(ctx);
    let plain = options.is_empty() && session.is_empty();
    let (snapshot_extra, mut staging) = options.resolve_with_session(ctx)?;
    staging.case_sensitive = !crate::spark_door_case_insensitive(ctx.state().config().options());
    let concurrency = repark_iceberg::write::concurrency_from_ctx(ctx);
    let staged_table =
        &repark_iceberg::write::staged_publish_table(staged, path_based).map_err(iceberg_err)?;
    let data_files = if plain {
        write_ctas_query(ctx, staged_table, query).await?
    } else {
        let stream = query.execute_stream().await?;
        if staged_table
            .metadata()
            .default_partition_spec()
            .is_unpartitioned()
        {
            repark_iceberg::write::stage_unpartitioned_stream_with_overrides(
                staged_table,
                stream,
                concurrency,
                &staging,
            )
            .await?
        } else {
            repark_iceberg::write::stage_partitioned_stream_with_overrides(
                staged_table,
                stream,
                &staging,
                concurrency,
            )
            .await?
        }
    };
    if plain && (replace_write || !data_files.is_empty()) {
        return Ok(CtasCommit::Staged(data_files));
    }
    let written = repark_iceberg::write::written_paths(&data_files);
    let tx = Transaction::new(staged_table);
    let tx = if replace_write {
        let engine =
            repark_iceberg::write::EngineSummary::for_overwrite(staged_table, &data_files, None);
        let (_, summary) = repark_iceberg::write::summary_with_extras(&snapshot_extra, &engine)?;
        tx.overwrite_files()
            .overwrite_by_row_filter(iceberg::expr::Predicate::AlwaysTrue)
            .add_files(data_files)
            .allow_empty_commit()
            .set_snapshot_properties(summary)
            .apply(tx)
    } else {
        let engine =
            repark_iceberg::write::EngineSummary::for_append(staged_table, &data_files, None);
        let (_, summary) = repark_iceberg::write::summary_with_extras(&snapshot_extra, &engine)?;
        tx.merge_append()
            .add_data_files(data_files)
            .set_snapshot_properties(summary)
            .apply(tx)
    }
    .map_err(iceberg_err)?;
    let table = tx.apply_locally().await.map_err(iceberg_err)?;
    Ok(CtasCommit::Applied(Box::new(table), written))
}

#[allow(clippy::too_many_arguments)]
async fn finish_ctas_staged_commit(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    staged: StagedTableTransaction,
    replace_base: Option<String>,
    query: DataFrame,
    options: &crate::write_options::StatementWriteOptions,
    replace_write: bool,
    local_create: Option<LocalCreate>,
    path_based: bool,
) -> Result<()> {
    let outcome =
        prepare_ctas_commit(ctx, &staged, query, options, replace_write, path_based).await;
    let (table, written) = match outcome {
        Ok(CtasCommit::Applied(table, written)) => (*table, written),
        Ok(CtasCommit::Staged(data_files)) => {
            repark_iceberg::write::commit_staged(staged, data_files, catalog.as_ref())
                .await
                .map_err(iceberg_err)?;
            return Ok(());
        }
        Err(error) => {
            repark_iceberg::write::discard_unpublished_create(&staged).await;
            discard_local_create(local_create).await;
            return Err(error);
        }
    };
    if local_create.is_some()
        && let Some(begin) = staged.table().metadata_location()
        && table.metadata_location() != Some(begin)
        && !table
            .metadata()
            .metadata_log()
            .iter()
            .any(|entry| entry.metadata_file == begin)
    {
        repark_iceberg::write::discard_unpublished_create(&staged).await;
    }
    repark_iceberg::write::publish_applied(
        catalog.as_ref(),
        staged.table(),
        staged.mode(),
        table,
        replace_base,
        &written,
    )
    .await
    .map_err(iceberg_err)?;
    Ok(())
}

/// Stream a CTAS SELECT into Iceberg data files, honouring session write concurrency.
/// # Errors
/// Propagates stream, conform, or writer errors from `repark-write`.
pub(crate) async fn write_ctas_query(
    ctx: &SessionContext,
    table: &iceberg::table::Table,
    query: DataFrame,
) -> Result<Vec<iceberg::spec::DataFile>> {
    let concurrency = repark_iceberg::write::concurrency_from_ctx(ctx);
    let case_insensitive = crate::spark_door_case_insensitive(ctx.state().config().options());
    let task_ctx = Arc::new(query.task_ctx());
    let plan = query.create_physical_plan().await?;
    repark_iceberg::write::write_data_files_from_plan(
        table,
        plan,
        task_ctx,
        concurrency,
        case_insensitive,
    )
    .await
}

/// Resolve table location and `FileIO` for staged CTAS before any data write.
pub(crate) struct CreatePlan {
    pub(crate) location: String,
    pub(crate) file_io: FileIO,
}

pub(crate) fn check_custom_location(
    location: Option<&str>,
    replacing: bool,
    service_managed: bool,
    form: &str,
) -> Result<()> {
    let Some(location) = location else {
        return Ok(());
    };
    if replacing {
        return Err(DataFusionError::NotImplemented(format!(
            "CREATE TABLE … LOCATION is not supported for Iceberg {form} OR REPLACE yet — the \
             replace keeps the existing table location; omit LOCATION"
        )));
    }
    if service_managed {
        return Err(DataFusionError::NotImplemented(format!(
            "CREATE TABLE … LOCATION '{location}' is not supported for Iceberg {form} on a \
             service-managed catalog — the service assigns the table location (Glue / S3 \
             Tables); omit LOCATION"
        )));
    }
    Ok(())
}

/// Resolve the [`CreatePlan`] for a staged CTAS create.
/// # Errors
/// Returns a plan error if the location cannot be resolved or uses an unsupported scheme.
pub(crate) async fn resolve_create_plan(
    catalog: &dyn Catalog,
    catalogs: &CatalogRegistry,
    ctas: &Ctas,
) -> Result<CreatePlan> {
    resolve_create_plan_for(
        catalog,
        catalogs,
        &ctas.catalog,
        &ctas.namespace,
        &ctas.table,
        &ctas.full_name,
        ctas.location.as_deref(),
    )
    .await
}

/// Shared staged-create location + `FileIO` resolution for CTAS and column-def CREATE.
/// # Errors
/// Location-policy / `FileIO` failures as [`DataFusionError`].
pub(crate) async fn resolve_create_plan_for(
    catalog: &dyn Catalog,
    catalogs: &CatalogRegistry,
    catalog_name: &str,
    namespace: &NamespaceIdent,
    table: &str,
    full_name: &str,
    custom_location: Option<&str>,
) -> Result<CreatePlan> {
    if let Some(location) = custom_location {
        reject_path_escape_ident(catalog_name, "catalog")?;
        for part in namespace.as_ref() {
            reject_path_escape_ident(part.as_str(), "namespace")?;
        }
        reject_path_escape_ident(table, "table")?;
        catalog
            .get_namespace(namespace)
            .await
            .map_err(iceberg_err)?;
        let ident = TableIdent::new(namespace.clone(), table.to_string());
        catalogs.refuse_custom_location(catalog_name, &ident, location)?;
        let file_io =
            repark_iceberg::catalog::file_io_for_location(location, catalog.properties())?;
        return Ok(CreatePlan {
            location: location.to_string(),
            file_io,
        });
    }
    // The policy is registered alongside the handle.
    let location_policy = catalogs
        .location_policy(catalog_name)
        .unwrap_or(LocationPolicy::RequireExplicitLocation);
    let location = resolve_table_create_location(
        catalog,
        catalog_name,
        namespace,
        table,
        full_name,
        location_policy,
        catalogs.warehouse_layout_root(catalog_name),
    )
    .await?;
    let file_io = repark_iceberg::catalog::file_io_for_location(&location, catalog.properties())?;
    Ok(CreatePlan { location, file_io })
}

/// Resolve a table location for staged create, preferring `location` then `location_uri`.
pub(crate) async fn resolve_table_create_location(
    catalog: &dyn Catalog,
    catalog_name: &str,
    namespace_ident: &NamespaceIdent,
    table: &str,
    full_name: &str,
    policy: LocationPolicy,
    layout_root: Option<PathBuf>,
) -> Result<String> {
    let namespace = catalog
        .get_namespace(namespace_ident)
        .await
        .map_err(iceberg_err)?;
    // Reject path-escape segments in identifiers before composing a warehouse path.
    reject_path_escape_ident(catalog_name, "catalog")?;
    for part in namespace_ident.as_ref() {
        reject_path_escape_ident(part.as_str(), "namespace")?;
    }
    reject_path_escape_ident(table, "table")?;

    if let Some(prefix) =
        repark_iceberg::catalog::resolve_namespace_location(namespace.properties())
    {
        let prefix = prefix.trim_end_matches('/');
        return Ok(format!("{prefix}/{table}"));
    }
    if let Some(mut path) = layout_root {
        for part in namespace_ident.as_ref() {
            path.push(part.as_str());
        }
        path.push(table);
        return Ok(path.to_string_lossy().into_owned());
    }
    match policy {
        // The fallback root is resolved once at catalog registration and carried on the policy.
        LocationPolicy::TempFallbackAllowed { root } => {
            let mut path = root;
            path.push("repark_ctas");
            path.push(catalog_name);
            for part in namespace_ident.as_ref() {
                path.push(part.as_str());
            }
            path.push(table);
            Ok(path.to_string_lossy().into_owned())
        }
        // Routed to service-managed create-first before this resolver is consulted.
        LocationPolicy::ServiceManagedLocation => Err(DataFusionError::Internal(format!(
            "create location resolver reached for service-managed catalog `{catalog_name}` — \
             create-first routing bug"
        ))),
        LocationPolicy::DatabaseUnderWarehouse { warehouse } => Ok(
            LocationPolicy::database_table_location(&warehouse, namespace_ident, table),
        ),
        LocationPolicy::DatabaseLocationOnly => Err(DataFusionError::Plan(
            LocationPolicy::NO_WAREHOUSE.to_string(),
        )),
        LocationPolicy::RequireExplicitLocation => Err(DataFusionError::Plan(format!(
            "cannot resolve a storage location for create target `{full_name}`: namespace \
             `{namespace_ident}` in catalog `{catalog_name}` has no `location` (or \
             `location_uri`) property. Create the namespace with its warehouse path first, using \
             EITHER SQL — `CREATE NAMESPACE {catalog_name}.{namespace_ident} LOCATION \
             's3://.../{namespace_ident}'` (or `CREATE NAMESPACE {catalog_name}.{namespace_ident} \
             WITH DBPROPERTIES ('location' = 's3://.../{namespace_ident}')`) — OR the programmatic \
             API — `spark.create_namespace(\"{catalog_name}\", \"{namespace_ident}\", \
             location=\"s3://.../{namespace_ident}\")` — so RePark writes to the intended warehouse \
             instead of a temporary directory."
        ))),
    }
}

/// How this CTAS reaches its target, resolved BEFORE the SELECT runs (ADV-3).
pub(crate) enum CtasMode {
    /// Create on a catalog whose locations `RePark` chooses.
    StagedCreate(CreatePlan),
    /// Create on a [`LocationPolicy::ServiceManagedLocation`] catalog.
    ServiceManagedCreate,
    /// OR REPLACE of an existing table: stage against the existing table's own location.
    Replace,
}

/// Pre-SELECT validation for a service-managed CTAS create.
/// # Errors
/// Returns a plan error if the namespace cannot be loaded or an identifier fails hygiene.
pub(crate) async fn validate_service_managed_target(
    catalog: &dyn Catalog,
    ctas: &Ctas,
) -> Result<()> {
    catalog
        .get_namespace(&ctas.namespace)
        .await
        .map_err(iceberg_err)?;
    reject_path_escape_ident(ctas.catalog.as_str(), "catalog")?;
    for part in ctas.namespace.as_ref() {
        reject_path_escape_ident(part.as_str(), "namespace")?;
    }
    reject_path_escape_ident(ctas.table.as_str(), "table")
}

/// Execute service-managed CTAS: create-first, streamed append, one publish, drop-on-abort.
/// # Errors
/// Returns create errors and names both the source failure and any abort failure.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_ctas_service_managed(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    catalog: &Arc<dyn Catalog>,
    ctas: &Ctas,
    table_ident: TableIdent,
    iceberg_schema: iceberg::spec::Schema,
    partition_spec: Option<UnboundPartitionSpec>,
    format_version: iceberg::spec::FormatVersion,
    query: DataFrame,
    options: &crate::write_options::StatementWriteOptions,
) -> Result<DataFrame> {
    // Location deliberately not set: the service assigns it.
    let mut properties = catalogs.table_creation_properties(&ctas.catalog, &ctas.properties);
    crate::create_table::stamp_owner(ctx, &mut properties);
    repark_iceberg::write::refuse_encrypted_properties(&properties, &table_ident)?;
    let creation = TableCreation::builder()
        .name(ctas.table.clone())
        .schema(iceberg_schema)
        .partition_spec_opt(partition_spec)
        .format_version(format_version)
        .properties(properties)
        .build();
    let (table, attempt) = catalog
        .create_table(&ctas.namespace, creation)
        .await
        .and_then(iceberg::table::Table::begin_write)
        .map_err(iceberg_err)?;

    // From here the table EXISTS in the catalog: any failure below aborts by dropping it.
    let write_result: Result<()> = async {
        let session = repark_iceberg::write::session_write_conf_from_ctx(ctx);
        if options.is_empty() && session.is_empty() {
            let data_files = write_ctas_query(ctx, &table, query).await?;
            if ctas.or_replace {
                repark_iceberg::write::commit_replace_write(catalog, &table, data_files).await?;
            } else if !data_files.is_empty() {
                repark_iceberg::write::commit_append(catalog, &table, data_files).await?;
            }
            return Ok(());
        }
        let (snapshot_extra, mut staging) = options.resolve_with_session(ctx)?;
        staging.case_sensitive =
            !crate::spark_door_case_insensitive(ctx.state().config().options());
        let concurrency = repark_iceberg::write::concurrency_from_ctx(ctx);
        let stream = query.execute_stream().await?;
        let data_files = if table.metadata().default_partition_spec().is_unpartitioned() {
            repark_iceberg::write::stage_unpartitioned_stream_with_overrides(
                &table,
                stream,
                concurrency,
                &staging,
            )
            .await?
        } else {
            repark_iceberg::write::stage_partitioned_stream_with_overrides(
                &table,
                stream,
                &staging,
                concurrency,
            )
            .await?
        };
        if ctas.or_replace {
            repark_iceberg::write::commit_replace_write_with_summary(
                catalog,
                &table,
                data_files,
                &snapshot_extra,
            )
            .await?;
        } else {
            repark_iceberg::write::commit_append_with_summary(
                catalog,
                &table,
                data_files,
                &snapshot_extra,
                None,
            )
            .await?;
        }
        Ok(())
    }
    .await;

    if let Err(write_err) = attempt.finish(write_result).await {
        if repark_iceberg::write::is_commit_state_unknown(&write_err) {
            return Err(write_err);
        }
        return Err(match catalog.drop_table(&table_ident).await {
            Ok(()) => DataFusionError::Execution(format!(
                "CTAS into `{}` failed after the table was created (service-managed location); \
                 the incomplete table was dropped (create-first abort). Original error: \
                 {write_err}",
                ctas.full_name
            )),
            Err(drop_err) => DataFusionError::Execution(format!(
                "CTAS into `{}` failed after the table was created (service-managed location), \
                 AND the abort `drop_table` ALSO failed — an incomplete table may remain. \
                 Original error: {write_err}; drop error: {drop_err}",
                ctas.full_name
            )),
        });
    }

    let namespace = namespace_schema_name(&ctas.namespace);
    reregister(ctx, Arc::clone(catalog), &ctas.catalog, &namespace).await?;
    ctx.read_empty()
}

pub(crate) fn refuse_unsupported_create_table_clauses(
    create: &CreateTable,
    form: &str,
) -> Result<()> {
    if let Some(formats) = create.hive_formats.as_ref() {
        let has_hive_shape = formats.row_format.is_some()
            || formats.serde_properties.is_some()
            || formats.storage.is_some();
        if has_hive_shape {
            return Err(DataFusionError::NotImplemented(format!(
                "CREATE TABLE Hive storage clauses (ROW FORMAT / SERDE / STORED AS) are not \
                 supported for Iceberg {form} yet — Iceberg tables use parquet (or the \
                 write.format.default table property)"
            )));
        }
    }
    if create.file_format.is_some() {
        return Err(DataFusionError::NotImplemented(format!(
            "CREATE TABLE file-format clause is not supported for Iceberg {form} yet — use \
             TBLPROPERTIES ('write.format.default' = 'parquet') when needed"
        )));
    }
    match &create.table_options {
        CreateTableOptions::None
        | CreateTableOptions::TableProperties(_)
        | CreateTableOptions::Options(_) => {}
        CreateTableOptions::Plain(options) | CreateTableOptions::With(options) => {
            if !options.is_empty() {
                return Err(DataFusionError::NotImplemented(format!(
                    "CREATE TABLE WITH/plain options are not supported for Iceberg \
                     {form} yet — use TBLPROPERTIES for Iceberg table properties"
                )));
            }
        }
    }
    Ok(())
}
