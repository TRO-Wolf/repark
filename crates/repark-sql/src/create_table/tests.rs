//! `CREATE TABLE` clause-refusal unit tests.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{CatalogBuilder, TableCommit, TableUpdate};
use tempfile::TempDir;

use super::*;

/// Parse a `CREATE TABLE` fixture into the AST node the handler receives.
fn create_of(sql: &str) -> CreateTable {
    let mut statements = Parser::parse_sql(&GenericDialect {}, sql)
        .unwrap_or_else(|err| panic!("fixture must parse (`{sql}`): {err}"));
    match statements.remove(0) {
        datafusion::sql::sqlparser::ast::Statement::CreateTable(create) => create,
        other => panic!("fixture must be a CREATE TABLE, got {other:?}"),
    }
}

fn form_of(create: &CreateTable) -> &'static str {
    if create.query.is_some() {
        "CREATE TABLE AS SELECT"
    } else {
        "CREATE TABLE"
    }
}

/// Every clause that would otherwise be dropped refuses, naming itself.
#[test]
fn silently_droppable_clauses_all_refuse() {
    let cases: &[(&str, &str)] = &[
        ("CREATE TEMPORARY TABLE c.s.t AS SELECT 1 AS a", "TEMPORARY"),
        (
            "CREATE EXTERNAL TABLE c.s.t (a INT) STORED AS PARQUET LOCATION 'file:///w'",
            "EXTERNAL",
        ),
        ("CREATE TABLE c.s.t (a INT) COMMENT 'hi'", "COMMENT"),
        (
            "CREATE TABLE c.s.t (a INT) LOCATION 'file:///w/t'",
            "LOCATION",
        ),
    ];
    for (sql, token) in cases {
        let create = create_of(sql);
        let err = refuse_unsupported_clauses(&create, form_of(&create))
            .unwrap_err()
            .to_string();
        assert!(err.contains(token), "`{sql}` must name `{token}`: {err}");
    }
}

/// The bare `LOCATION` refusal points at the property spelling this door accepts.
#[test]
fn bare_location_refusal_offers_the_property_spelling() {
    let create = create_of("CREATE TABLE c.s.t (a INT) LOCATION 'file:///w/t'");
    let err = refuse_unsupported_clauses(&create, "CREATE TABLE")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("WITH (location = "),
        "must offer the WITH spelling: {err}"
    );
}

/// A column list with `AS SELECT`, and a create with neither, both refuse because the schema source is ambiguous.
#[test]
fn schema_source_must_be_unambiguous() {
    let both = create_of("CREATE TABLE c.s.t (a INT) AS SELECT 1 AS a");
    let err = refuse_unsupported_clauses(&both, "CREATE TABLE AS SELECT")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("may not be combined with AS SELECT"),
        "must name the class: {err}"
    );

    let neither = create_of("CREATE TABLE c.s.t");
    let err = refuse_unsupported_clauses(&neither, "CREATE TABLE")
        .unwrap_err()
        .to_string();
    assert!(err.contains("column list"), "must name the class: {err}");
}

/// A well-formed create passes the clause gate, proving the gate is selective.
#[test]
fn well_formed_creates_pass_the_clause_gate() {
    for sql in [
        "CREATE TABLE c.s.t AS SELECT 1 AS a",
        "CREATE OR REPLACE TABLE c.s.t WITH (format = 'PARQUET') AS SELECT 1 AS a",
        "CREATE TABLE IF NOT EXISTS c.s.t (a INT, b VARCHAR)",
    ] {
        let create = create_of(sql);
        refuse_unsupported_clauses(&create, form_of(&create))
            .unwrap_or_else(|err| panic!("`{sql}` must pass: {err}"));
    }
}

/// Only `WITH (…)` is read as properties; Spark's `TBLPROPERTIES` refuses with a steer.
#[test]
fn only_the_with_option_syntax_is_accepted() {
    let spark = create_of("CREATE TABLE c.s.t (a INT) TBLPROPERTIES ('k' = 'v')");
    let err = with_options(&spark, "CREATE TABLE")
        .unwrap_err()
        .to_string();
    assert!(err.contains("TBLPROPERTIES"), "must name it: {err}");
    assert!(err.contains("WITH (…)"), "must steer: {err}");

    let ansi = create_of("CREATE TABLE c.s.t WITH (format = 'PARQUET') AS SELECT 1 AS a");
    assert_eq!(
        with_options(&ansi, "CREATE TABLE AS SELECT")
            .expect("WITH is accepted")
            .len(),
        1
    );

    let none = create_of("CREATE TABLE c.s.t (a INT)");
    assert!(
        with_options(&none, "CREATE TABLE")
            .expect("no options is fine")
            .is_empty()
    );
}

/// A11: the DDL-time refuse names the column, nanosecond precision 9, and TIMESTAMP(6).
#[test]
fn nanosecond_timestamp_columns_refuse_with_column_and_precision() {
    let schema = Schema::new(vec![
        Field::new("ok", DataType::Int64, true),
        Field::new(
            "event_at",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        ),
    ]);
    let err = refuse_nanosecond_timestamp_columns(&schema, "CREATE TABLE", &[])
        .expect_err("ns timestamp must refuse")
        .to_string();
    assert!(err.contains("`event_at`"), "must name the column: {err}");
    assert!(
        err.contains("nanosecond") && err.contains("(9)"),
        "must name precision 9: {err}"
    );
    assert!(
        err.contains("microsecond") && err.contains("TIMESTAMP(6)"),
        "must name the supported spelling: {err}"
    );
    assert!(
        !err.contains("`ok`"),
        "must not blame a non-timestamp sibling: {err}"
    );
}

/// A zoned nanosecond timestamp is the same refuse (`timestamptz_ns` is also v2-illegal).
#[test]
fn nanosecond_timestamptz_columns_refuse() {
    let schema = Schema::new(vec![Field::new(
        "when_tz",
        DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
        true,
    )]);
    let err = refuse_nanosecond_timestamp_columns(&schema, "CREATE TABLE", &[])
        .expect_err("ns timestamptz must refuse")
        .to_string();
    assert!(err.contains("`when_tz`"), "must name the column: {err}");
    assert!(err.contains("nanosecond"), "must name the unit: {err}");
}

/// Positive control: microsecond (and non-timestamp) schemas pass the gate.
#[test]
fn microsecond_timestamp_columns_pass_the_ns_gate() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "event_at",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(
            "when_tz",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ),
    ]);
    refuse_nanosecond_timestamp_columns(&schema, "CREATE TABLE", &[])
        .unwrap_or_else(|err| panic!("µs timestamps must pass: {err}"));
}

type BoxedCatalogFuture<'a, T> = Pin<Box<dyn Future<Output = iceberg::Result<T>> + Send + 'a>>;

#[derive(Debug)]
struct UnknownOutcomeCatalog {
    inner: Arc<dyn Catalog>,
    service_root: String,
    drop_table_calls: AtomicUsize,
    stamped_operation_id: Mutex<Option<String>>,
}

impl UnknownOutcomeCatalog {
    fn drop_table_calls(&self) -> usize {
        self.drop_table_calls.load(Ordering::SeqCst)
    }

    fn captured_operation_id(&self) -> String {
        self.stamped_operation_id
            .lock()
            .expect("capture lock")
            .clone()
            .expect("the commit must stamp an engine.operation-id")
    }
}

impl Catalog for UnknownOutcomeCatalog {
    fn list_namespaces<'life0, 'life1, 'async_trait>(
        &'life0 self,
        parent: Option<&'life1 NamespaceIdent>,
    ) -> BoxedCatalogFuture<'async_trait, Vec<NamespaceIdent>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.list_namespaces(parent)
    }

    fn create_namespace<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> BoxedCatalogFuture<'async_trait, iceberg::Namespace>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.create_namespace(namespace, properties)
    }

    fn get_namespace<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
    ) -> BoxedCatalogFuture<'async_trait, iceberg::Namespace>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.get_namespace(namespace)
    }

    fn namespace_exists<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
    ) -> BoxedCatalogFuture<'async_trait, bool>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.namespace_exists(namespace)
    }

    fn update_namespace<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> BoxedCatalogFuture<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.update_namespace(namespace, properties)
    }

    fn drop_namespace<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
    ) -> BoxedCatalogFuture<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.drop_namespace(namespace)
    }

    fn list_tables<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
    ) -> BoxedCatalogFuture<'async_trait, Vec<TableIdent>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.list_tables(namespace)
    }

    fn create_table<'life0, 'life1, 'async_trait>(
        &'life0 self,
        namespace: &'life1 NamespaceIdent,
        creation: TableCreation,
    ) -> BoxedCatalogFuture<'async_trait, iceberg::table::Table>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let mut creation = creation;
        if creation.location.is_none() {
            creation.location = Some(format!(
                "{}/{}/{}",
                self.service_root,
                namespace.to_url_string(),
                creation.name
            ));
        }
        self.inner.create_table(namespace, creation)
    }

    fn load_table<'life0, 'life1, 'async_trait>(
        &'life0 self,
        table: &'life1 TableIdent,
    ) -> BoxedCatalogFuture<'async_trait, iceberg::table::Table>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.load_table(table)
    }

    fn drop_table<'life0, 'life1, 'async_trait>(
        &'life0 self,
        table: &'life1 TableIdent,
    ) -> BoxedCatalogFuture<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.drop_table_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.drop_table(table)
    }

    fn table_exists<'life0, 'life1, 'async_trait>(
        &'life0 self,
        table: &'life1 TableIdent,
    ) -> BoxedCatalogFuture<'async_trait, bool>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.table_exists(table)
    }

    fn rename_table<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        src: &'life1 TableIdent,
        dest: &'life2 TableIdent,
    ) -> BoxedCatalogFuture<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.rename_table(src, dest)
    }

    fn register_table<'life0, 'life1, 'async_trait>(
        &'life0 self,
        table: &'life1 TableIdent,
        metadata_location: String,
    ) -> BoxedCatalogFuture<'async_trait, iceberg::table::Table>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.register_table(table, metadata_location)
    }

    fn update_table<'life0, 'async_trait>(
        &'life0 self,
        mut commit: TableCommit,
    ) -> BoxedCatalogFuture<'async_trait, iceberg::table::Table>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let stamped = commit
                .take_updates()
                .iter()
                .find_map(|update| match update {
                    TableUpdate::AddSnapshot { snapshot } => snapshot
                        .summary()
                        .additional_properties
                        .get(repark_iceberg::write::merge::OPERATION_ID_PROP)
                        .cloned(),
                    _ => None,
                });
            *self.stamped_operation_id.lock().expect("capture lock") = stamped;
            Err(iceberg::Error::new(
                iceberg::ErrorKind::CommitStateUnknown,
                "lost UpdateTable response".to_string(),
            ))
        })
    }
}

#[tokio::test]
async fn service_managed_ctas_commit_state_unknown_keeps_table_and_surfaces_class() {
    let warehouse = TempDir::new().expect("warehouse");
    let root = warehouse.path().to_str().expect("utf8").to_string();
    let inner: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), root.clone())]),
            )
            .await
            .expect("memory catalog"),
    );
    inner
        .create_namespace(&NamespaceIdent::new("sales".to_string()), HashMap::new())
        .await
        .expect("create namespace");
    let svc = Arc::new(UnknownOutcomeCatalog {
        inner,
        service_root: format!("{root}/svc-assigned"),
        drop_table_calls: AtomicUsize::new(0),
        stamped_operation_id: Mutex::new(None),
    });
    let handle: Arc<dyn Catalog> = svc.clone();

    let ctx = SessionContext::new();
    repark_iceberg::catalog::register_iceberg_catalog(&ctx, "svc", handle.clone())
        .await
        .expect("register catalog");
    let mut catalogs = CatalogRegistry::new();
    catalogs.insert(
        "svc".to_string(),
        handle,
        LocationPolicy::ServiceManagedLocation,
    );
    let read_only = HashSet::new();
    let error = crate::execute(
        EngineContext::new(&ctx, &catalogs, &read_only),
        "CREATE TABLE svc.sales.t AS SELECT 1 AS id",
    )
    .await
    .expect_err("the ambiguous commit outcome must surface");
    assert_eq!(
        svc.drop_table_calls(),
        0,
        "an ambiguous commit is NOT abort-dropped — the create may have landed"
    );
    assert!(
        catalogs["svc"]
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("sales".to_string()),
                "t".to_string()
            ))
            .await
            .expect("table_exists"),
        "the possibly-committed table stays for the operator (or an IF NOT EXISTS retry)"
    );
    match repark_core::engine_err(error) {
        repark_core::Error::CommitStateUnknown { operation_id, .. } => {
            assert_eq!(
                operation_id.as_deref(),
                Some(svc.captured_operation_id().as_str()),
                "the exception carries the operation id the commit attempted to stamp"
            );
        }
        other => panic!("expected Error::CommitStateUnknown, got {other:?}"),
    }
}

#[tokio::test]
async fn a_glue_database_without_a_location_holds_a_native_table() {
    let warehouse = TempDir::new().expect("warehouse");
    let root = warehouse.path().to_str().expect("utf8").to_string();
    let handle: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), root.clone())]),
            )
            .await
            .expect("memory catalog"),
    );
    handle
        .create_namespace(&NamespaceIdent::new("sales".to_string()), HashMap::new())
        .await
        .expect("create namespace");
    let ctx = SessionContext::new();
    repark_iceberg::catalog::register_iceberg_catalog(&ctx, "gc", handle.clone())
        .await
        .expect("register catalog");
    let mut catalogs = CatalogRegistry::new();
    catalogs.insert(
        "gc".to_string(),
        handle.clone(),
        LocationPolicy::DatabaseUnderWarehouse {
            warehouse: root.clone(),
        },
    );
    let read_only = HashSet::new();
    let engine = || EngineContext::new(&ctx, &catalogs, &read_only);
    crate::execute(engine(), "CREATE TABLE gc.sales.t (id INT)")
        .await
        .expect("create");
    let table = handle
        .load_table(&TableIdent::new(
            NamespaceIdent::new("sales".to_string()),
            "t".to_string(),
        ))
        .await
        .expect("load");
    assert_eq!(table.metadata().location(), format!("{root}/sales.db/t"));
}
