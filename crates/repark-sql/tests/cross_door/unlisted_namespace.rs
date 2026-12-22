use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion::arrow::util::pretty::pretty_format_batches;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::view::View;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
    ViewCreation,
};
use repark_core::{ReparkSession, SqlDialect};
use repark_iceberg::catalog::{EncryptionGuardCatalog, memory_catalog};
use repark_iceberg::view::{ViewDefinition, ViewTarget, create_or_replace_view};
use repark_spark::{SparkDialect, SparkExtension};
use repark_sql::AnsiDialect;
use tempfile::TempDir;

#[derive(Default)]
struct Refused {
    listings: HashSet<String>,
    tables: HashSet<String>,
    namespaces: HashSet<String>,
    listed: usize,
}

struct RefusingCatalog {
    inner: Arc<dyn Catalog>,
    refused: Mutex<Refused>,
}

impl std::fmt::Debug for RefusingCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(formatter)
    }
}

fn denial(action: &str) -> String {
    format!("User: least/privilege is not authorized to perform: s3tables:{action}")
}

fn denied(action: &str) -> Error {
    let message = denial(action);
    let meta = format!(
        "ErrorMetadata {{ code: Some(\"AccessDeniedException\"), message: Some({message:?}), \
         extras: None }}"
    );
    Error::new(
        ErrorKind::Unexpected,
        format!(
            "Operation failed for hitting aws sdk error: ServiceError(ServiceError {{ source: \
             Unhandled(Unhandled {{ source: {meta}, meta: {meta} }}), raw: Response {{ status: \
             StatusCode(403), headers: {{}}, body: {message:?} }} }})"
        ),
    )
}

impl RefusingCatalog {
    fn refused(&self) -> MutexGuard<'_, Refused> {
        self.refused.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn table(&self, table: &TableIdent) -> iceberg::Result<()> {
        if self.refused().tables.contains(&table.namespace().join(".")) {
            return Err(denied("GetTable"));
        }
        Ok(())
    }

    fn namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        if self.refused().namespaces.contains(&namespace.join(".")) {
            return Err(denied("GetNamespace"));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Catalog for RefusingCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.namespace(namespace)?;
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.namespace(namespace)?;
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        {
            let mut refused = self.refused();
            refused.listed += 1;
            if refused.listings.contains(&namespace.join(".")) {
                return Err(denied("ListTables"));
            }
        }
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.table(table)?;
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.table(table)?;
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, location: String) -> iceberg::Result<Table> {
        self.inner.register_table(table, location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }

    async fn publish_create_table(&self, table: Table) -> iceberg::Result<Table> {
        self.inner.publish_create_table(table).await
    }

    async fn publish_replace_table(
        &self,
        table: Table,
        base: Option<String>,
    ) -> iceberg::Result<Table> {
        self.inner.publish_replace_table(table, base).await
    }

    async fn list_views(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_views(namespace).await
    }

    async fn create_view(
        &self,
        namespace: &NamespaceIdent,
        creation: ViewCreation,
    ) -> iceberg::Result<View> {
        self.inner.create_view(namespace, creation).await
    }

    async fn load_view(&self, view: &TableIdent) -> iceberg::Result<View> {
        self.inner.load_view(view).await
    }

    async fn view_exists(&self, view: &TableIdent) -> iceberg::Result<bool> {
        self.inner.view_exists(view).await
    }

    fn properties(&self) -> &HashMap<String, String> {
        self.inner.properties()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Door {
    Native,
    Spark,
}

struct Bed {
    session: ReparkSession,
    catalog: Arc<RefusingCatalog>,
    _root: TempDir,
}

const LISTINGS: u8 = 1;
const NAMESPACES: u8 = 2;
const TABLES: u8 = 4;

async fn bed(door: Door, refusals: u8) -> Bed {
    let root = TempDir::new().expect("root");
    let warehouse = root.path().to_str().expect("utf8");
    let inner = memory_catalog(warehouse).await.expect("catalog");
    for name in ["own", "other"] {
        let location = HashMap::from([("location".to_string(), format!("{warehouse}/{name}"))]);
        inner
            .create_namespace(&NamespaceIdent::new(name.to_string()), location)
            .await
            .expect("namespace");
    }
    let catalog = Arc::new(RefusingCatalog {
        inner,
        refused: Mutex::default(),
    });
    let handle = EncryptionGuardCatalog::install(Arc::clone(&catalog) as Arc<dyn Catalog>);
    let seeder = session(Door::Spark);
    seeder
        .register_iceberg_catalog("ice", Arc::clone(&handle))
        .await
        .expect("seeder");
    for namespace in ["own", "other"] {
        for statement in [
            format!("CREATE TABLE ice.{namespace}.t (id INT, v INT) USING iceberg"),
            format!("INSERT INTO ice.{namespace}.t VALUES (1, 10), (2, 20), (3, 30)"),
        ] {
            run(&seeder, &statement).await.expect("seed");
        }
    }
    for (bit, set) in [(LISTINGS, 0), (NAMESPACES, 1), (TABLES, 2)] {
        if refusals & bit == 0 {
            continue;
        }
        let mut refused = catalog.refused();
        let set = match set {
            0 => &mut refused.listings,
            1 => &mut refused.namespaces,
            _ => &mut refused.tables,
        };
        set.insert("other".to_string());
    }
    add_view(catalog.inner.as_ref(), warehouse).await;
    let session = session(door);
    session
        .register_iceberg_catalog("ice", handle)
        .await
        .expect("a refused listing must not fail the session");
    Bed {
        session,
        catalog,
        _root: root,
    }
}

async fn add_view(catalog: &dyn Catalog, warehouse: &str) {
    let id = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into();
    let target = ViewTarget {
        catalog_name: "ice",
        catalog,
        namespace: &NamespaceIdent::new("other".to_string()),
        namespace_name: "other",
        view_name: "seen",
    };
    let definition = ViewDefinition {
        sql: "SELECT id FROM ice.other.t".to_string(),
        schema: Schema::builder()
            .with_fields(vec![id])
            .build()
            .expect("schema"),
        properties: HashMap::new(),
        warehouse: warehouse.to_string(),
        location_override: None,
        default_catalog: "ice".to_string(),
    };
    create_or_replace_view(&target, false, false, definition)
        .await
        .expect("view");
}

fn session(door: Door) -> ReparkSession {
    let builder = ReparkSession::builder().config("repark.sql.allowCreateFormatVersion3", "true");
    match door {
        Door::Native => builder
            .config("datafusion.catalog.information_schema", "true")
            .with_sql_dialect(Arc::new(AnsiDialect) as Arc<dyn SqlDialect>),
        Door::Spark => builder
            .with_sql_dialect(Arc::new(SparkDialect))
            .with_extension(Arc::new(SparkExtension)),
    }
    .build()
    .expect("session")
}

async fn run(session: &ReparkSession, sql: &str) -> Result<String, String> {
    let frame = session.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    pretty_format_batches(&batches)
        .map(|shown| shown.to_string())
        .map_err(|error| error.to_string())
}

const NATIVE_ANSWERS: &[&str] = &[
    "SELECT * FROM ice.other.t ORDER BY id",
    "INSERT INTO ice.other.t VALUES (4, 40)",
    "UPDATE ice.other.t SET v = 11 WHERE id = 1",
    "DELETE FROM ice.other.t WHERE id = 2",
    "MERGE INTO ice.other.t AS t USING ice.own.t AS s ON t.id = s.id \
     WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
    "SELECT * FROM ice.other.t ORDER BY id",
    "DESCRIBE ice.other.t",
    "SHOW COLUMNS FROM ice.other.t",
    "SHOW CREATE TABLE ice.other.t",
    "ALTER TABLE ice.other.t ADD COLUMN w BIGINT",
    "SELECT * FROM ice.other.t ORDER BY id",
    "SELECT count(*) FROM ice.other.\"t$snapshots\"",
    "TRUNCATE TABLE ice.other.t",
    "SELECT count(*) FROM ice.other.t",
];

const NATIVE_CREATES: &[&str] = &[
    "CREATE TABLE ice.other.made (id INT)",
    "INSERT INTO ice.other.made VALUES (7)",
    "CREATE TABLE ice.other.copied AS SELECT id FROM ice.other.made",
    "CREATE OR REPLACE TABLE ice.other.copied AS SELECT id FROM ice.own.t",
    "SELECT * FROM ice.other.copied ORDER BY id",
    "DROP TABLE ice.other.made",
];

const NATIVE_REFUSES: &[&str] = &[
    "SELECT * FROM ice.other.made",
    "INSERT INTO ice.other.absent VALUES (1)",
    "DESCRIBE ice.other.absent",
];

const SPARK_ANSWERS: &[&str] = &[
    "SELECT * FROM ice.other.t ORDER BY id",
    "INSERT INTO ice.other.t VALUES (4, 40)",
    "UPDATE ice.other.t SET v = 11 WHERE id = 1",
    "DELETE FROM ice.other.t WHERE id = 2",
    "MERGE INTO ice.other.t AS t USING ice.own.t AS s ON t.id = s.id \
     WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
    "SELECT * FROM ice.other.t ORDER BY id",
    "SELECT * FROM ice.other.seen ORDER BY id",
    "DESCRIBE TABLE ice.other.t",
    "DESCRIBE TABLE ice.other.t.files",
    "SHOW TBLPROPERTIES ice.other.t ('format-version')",
    "SHOW COLUMNS IN ice.other.t",
    "ALTER TABLE ice.other.t ADD COLUMN w BIGINT",
    "ALTER TABLE ice.other.t SET TBLPROPERTIES ('x' = 'y')",
    "ALTER TABLE ice.other.t CREATE BRANCH dev",
    "INSERT INTO ice.other.t.branch_dev VALUES (9, 90, 900)",
    "SELECT * FROM ice.other.t VERSION AS OF 'dev' ORDER BY id",
    "SELECT operation FROM ice.other.`t$snapshots` ORDER BY committed_at",
    "INSERT OVERWRITE ice.other.t SELECT 5, 50, 500",
    "SELECT * FROM ice.other.t ORDER BY id",
    "REFRESH TABLE ice.other.t",
    "TRUNCATE TABLE ice.other.t",
    "SELECT count(*) FROM ice.other.t",
];

const SPARK_CREATES: &[&str] = &[
    "CREATE TABLE ice.other.made (id INT) USING iceberg",
    "CREATE TABLE IF NOT EXISTS ice.other.made (id INT) USING iceberg",
    "INSERT INTO ice.other.made VALUES (7)",
    "CREATE TABLE ice.other.copied USING iceberg AS SELECT id FROM ice.other.made",
    "CREATE OR REPLACE TABLE ice.other.copied USING iceberg AS SELECT id FROM ice.own.t",
    "SELECT * FROM ice.other.copied ORDER BY id",
    "DROP TABLE ice.other.made",
    "DROP TABLE IF EXISTS ice.other.made",
];

const SPARK_REFUSES: &[&str] = &[
    "SELECT * FROM ice.other.made",
    "CREATE TABLE ice.other.copied (id INT) USING iceberg",
    "INSERT INTO ice.other.absent VALUES (1)",
    "UPDATE ice.other.absent SET v = 1",
    "DESCRIBE TABLE ice.other.absent",
    "DROP TABLE ice.other.absent",
];

fn answers(door: Door) -> &'static [&'static str] {
    match door {
        Door::Native => NATIVE_ANSWERS,
        Door::Spark => SPARK_ANSWERS,
    }
}

async fn same_answers(door: Door, refusals: u8, statements: &[&[&str]], succeeds: &[bool]) {
    let plain = bed(door, 0).await;
    let refused = bed(door, refusals).await;
    for (group, succeeds) in statements.iter().zip(succeeds) {
        for statement in *group {
            let expected = run(&plain.session, statement).await;
            assert_eq!(expected.is_ok(), *succeeds, "{statement}: {expected:?}");
            let seen = run(&refused.session, statement).await;
            assert_eq!(seen, expected, "{statement}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_statement_that_names_a_table_answers_as_in_a_listed_namespace() {
    let native = [NATIVE_ANSWERS, NATIVE_CREATES, NATIVE_REFUSES];
    let spark = [SPARK_ANSWERS, SPARK_CREATES, SPARK_REFUSES];
    same_answers(Door::Native, LISTINGS, &native, &[true, true, false]).await;
    same_answers(Door::Spark, LISTINGS, &spark, &[true, true, false]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_existing_table_answers_when_the_namespace_lookup_is_refused_too() {
    let refusals = LISTINGS | NAMESPACES;
    for door in [Door::Native, Door::Spark] {
        same_answers(door, refusals, &[answers(door)], &[true]).await;
        let bed = bed(door, refusals).await;
        for (table, exists) in [("t", true), ("absent", false)] {
            let found = bed
                .session
                .table_exists(&format!("ice.other.{table}"))
                .await;
            assert_eq!(found.expect("tableExists"), exists, "{table}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_load_names_the_table_and_the_service_reason_once() {
    let expected = format!(
        "Cannot load table `other.t`: AccessDeniedException: {}",
        denial("GetTable")
    );
    for door in [Door::Native, Door::Spark] {
        let bed = bed(door, LISTINGS | TABLES).await;
        for statement in answers(door) {
            if statement.contains("ice.other.seen") {
                continue;
            }
            let error = run(&bed.session, statement).await.expect_err(statement);
            assert_eq!(error.matches(&expected).count(), 1, "{statement}: {error}");
            assert_eq!(
                error.matches("AccessDenied").count(),
                1,
                "{statement}: {error}"
            );
        }
        let error = bed
            .session
            .table_exists("ice.other.t")
            .await
            .expect_err("tableExists does not turn a refusal into an answer");
        assert!(error.to_string().contains(&expected), "{error}");
        let error = bed.session.context().table("ice.other.t").await;
        let error = error.expect_err("the DataFrame API").to_string();
        assert!(error.contains(&expected), "{error}");
    }
}

fn refused_listing() -> String {
    format!(
        "Unexpected => Cannot list the tables of namespace `other`: AccessDeniedException: {}",
        denial("ListTables")
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_listing_of_the_refused_namespace_fails_and_only_while_it_is_refused() {
    let bed = bed(Door::Spark, LISTINGS).await;
    let session = &bed.session;
    let other = run(session, "SHOW TABLES IN ice.own")
        .await
        .expect("own lists")
        .replace("own  ", "other");
    for statement in [
        "SHOW TABLES IN ice.other",
        "SHOW TABLES IN ice.other LIKE 't*'",
        "SHOW TABLE EXTENDED IN ice.other LIKE 't*'",
        "DROP NAMESPACE ice.other",
        "DROP NAMESPACE ice.other CASCADE",
    ] {
        let error = run(session, statement).await.expect_err(statement);
        assert!(error.contains(&refused_listing()), "{statement}: {error}");
        assert_eq!(error.matches("AccessDenied").count(), 1, "{statement}");
    }
    let error = session
        .list_iceberg_table_names("ice", "other")
        .await
        .expect_err("listTables");
    assert_eq!(error.to_string(), refused_listing());
    let namespaces = run(session, "SHOW NAMESPACES IN ice").await.expect("lists");
    assert!(namespaces.contains("other") && namespaces.contains("own"));
    run(session, "USE ice.other").await.expect("USE");
    let error = run(session, "SHOW TABLES").await.expect_err("current");
    assert_eq!(error, refused_listing());
    session
        .refresh_catalog_provider("ice")
        .await
        .expect("a refresh survives the refusal");
    session
        .create_namespace("ice", "third", HashMap::new())
        .await
        .expect("a new namespace beside a refused one");
    bed.catalog.refused().listings.clear();
    for statement in ["SHOW TABLES IN ice.other", "SHOW TABLES"] {
        let listed = run(session, statement).await.expect(statement);
        assert!(listed.contains("| t "), "{listed}");
        assert_eq!(listed.lines().count(), other.lines().count(), "{listed}");
    }
    let names = session.list_iceberg_table_names("ice", "other").await;
    assert_eq!(names.expect("granted"), ["t"]);
}

async fn schema_tables(session: &ReparkSession, namespace: &str) -> String {
    let names = format!(
        "SELECT table_name FROM information_schema.tables \
         WHERE table_catalog = 'ice' AND table_schema = '{namespace}' ORDER BY table_name"
    );
    let listed = run(session, &names).await.expect("information_schema");
    let names = listed.lines().filter(|line| line.starts_with("| "));
    let names: Vec<&str> = names
        .skip(1)
        .map(|line| line.trim_matches(['|', ' ']))
        .collect();
    names.join(",")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn information_schema_lists_the_other_namespaces_and_catches_up() {
    let bed = bed(Door::Native, LISTINGS).await;
    let session = &bed.session;
    assert_eq!(schema_tables(session, "own").await, "t");
    assert_eq!(schema_tables(session, "other").await, "");
    run(session, "SHOW TABLES").await.expect("SHOW TABLES");
    run(session, "SELECT * FROM ice.other.t").await.expect("t");
    assert_eq!(schema_tables(session, "other").await, "t");
    run(session, "CREATE TABLE ice.other.made (id INT)")
        .await
        .expect("created");
    bed.catalog.refused().listings.clear();
    assert_eq!(schema_tables(session, "other").await, "made,t");
    let calls = bed.catalog.refused().listed;
    assert_eq!(schema_tables(session, "other").await, "made,t");
    assert_eq!(bed.catalog.refused().listed, calls, "the listing is kept");
}
