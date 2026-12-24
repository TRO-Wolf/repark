use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::datasource::MemTable;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use iceberg::spec::FormatVersion;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};
use iceberg_datafusion::IcebergCatalogProvider;
use tempfile::TempDir;

use crate::catalog::{CatalogCaches, IcebergCacheSettings, hadoop_catalog};

use super::concurrency::concurrency_from_ctx;
use super::faulty_storage_tests::{Fault, Faults, FaultyFactory};
use super::merge::execute_merge;
use super::meta_delete::{try_meta_delete_target, try_metadata_delete};
use super::row_level_tests::{
    Fixture, PLAIN, Row, Shape, arrow_schema, batch, files_under, fixture, fixture_in, fixture_on,
    merge, merged, register_changes, seeded, session_with, unchanged,
};
use super::statement_files::write_or_discard;
use super::write_options::{
    WriterStagingOverrides, append_with_statement_options,
    commit_overwrite_replace_all_with_summary, stage_overwrite_files_with,
};

const TEN_MEBIBYTES: usize = 10 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Statement {
    Delete,
    Update,
    Merge,
    DeleteIn,
    UpdateIn,
    Insert,
    Overwrite,
    Append,
    Replace,
    MetaDelete,
}

const ROW_LEVEL: [Statement; 5] = [
    Statement::Delete,
    Statement::Update,
    Statement::Merge,
    Statement::DeleteIn,
    Statement::UpdateIn,
];

const INSERTS: [Statement; 4] = [
    Statement::Insert,
    Statement::Overwrite,
    Statement::Append,
    Statement::Replace,
];

fn statements() -> impl Iterator<Item = Statement> {
    ROW_LEVEL.into_iter().chain(INSERTS)
}

impl Statement {
    async fn run(self, ctx: &SessionContext, table: &Fixture) -> Result<()> {
        match self {
            Self::Delete => table.delete(ctx, "id % 10 = 3").await,
            Self::Update => {
                let value = ("v", "concat('m', CAST(id AS VARCHAR))");
                table.update(ctx, value, "id % 10 = 3").await
            }
            Self::Merge => execute_merge(ctx, &table.catalog, &merge("changes")).await,
            Self::DeleteIn => sql(ctx, "DELETE FROM ice.sales.t WHERE id % 10 IN (3, 33)").await,
            Self::UpdateIn => {
                let update = "UPDATE ice.sales.t SET v = concat('m', CAST(id AS VARCHAR)) \
                              WHERE id % 10 IN (3, 33)";
                sql(ctx, update).await
            }
            Self::Insert => sql(ctx, "INSERT INTO ice.sales.t SELECT * FROM added").await,
            Self::Overwrite => sql(ctx, "INSERT OVERWRITE ice.sales.t SELECT * FROM added").await,
            Self::Append => {
                let rows = ctx.table("added").await?.execute_stream().await?;
                append_with_statement_options(
                    &table.catalog,
                    &table.table().await,
                    rows,
                    &[],
                    &WriterStagingOverrides::none(),
                    concurrency_from_ctx(ctx),
                    None,
                )
                .await
                .map(|_| ())
            }
            Self::Replace => {
                let rows = ctx.table("added").await?.execute_stream().await?;
                write_or_discard(table.table().await, |written| async move {
                    let staging = WriterStagingOverrides::none();
                    let concurrency = concurrency_from_ctx(ctx);
                    let files =
                        stage_overwrite_files_with(&written, rows, vec![], concurrency, &staging)
                            .await?;
                    let catalog = &table.catalog;
                    commit_overwrite_replace_all_with_summary(
                        catalog,
                        &written,
                        files,
                        None,
                        &[],
                        None,
                    )
                    .await
                })
                .await
                .map(|_| ())
            }
            Self::MetaDelete => {
                let text = "DELETE FROM ice.sales.t WHERE id < 100";
                let parsed = Parser::parse_sql(&GenericDialect {}, text).expect("parse");
                let target = try_meta_delete_target(&parsed[0])?.expect("a delete");
                assert!(try_metadata_delete(&table.catalog, &target, false).await?);
                Ok(())
            }
        }
    }

    fn rows(self) -> Vec<Row> {
        match self {
            Self::Delete | Self::DeleteIn => seeded(|id| (id % 10 != 3).then(|| unchanged(id))),
            Self::MetaDelete => seeded(|id| (id >= 100).then(|| unchanged(id))),
            Self::Merge => merged(),
            Self::Update | Self::UpdateIn => {
                let mut rows = merged();
                rows.retain(|row| row.0 < 600);
                rows
            }
            Self::Insert | Self::Append => {
                let mut rows = seeded(|id| Some(unchanged(id)));
                rows.extend(added_rows());
                rows.sort();
                rows
            }
            Self::Overwrite | Self::Replace => added_rows(),
        }
    }

    fn shapes(self) -> Vec<Shape> {
        let mut shapes = shapes();
        if INSERTS.contains(&self) {
            shapes.retain(|shape| shape.mode == "copy-on-write");
        }
        shapes
    }
}

const ADDED: std::ops::Range<i32> = 5000..5400;

fn added_rows() -> Vec<Row> {
    ADDED
        .map(|id| (id, Some(format!("a{id}")), id % 3))
        .collect()
}

fn register_added(ctx: &SessionContext) {
    let ids: Vec<i32> = ADDED.collect();
    let parts = ids
        .chunks(100)
        .map(|ids| vec![batch(ids, "a", |id| id % 3)])
        .collect();
    let table = MemTable::try_new(arrow_schema(), parts).expect("added rows");
    ctx.register_table("added", Arc::new(table))
        .expect("register");
}

async fn sql(ctx: &SessionContext, statement: &str) -> Result<()> {
    ctx.sql(statement).await?.collect().await.map(|_| ())
}

async fn session_on(table: &Fixture, min_group_bytes: usize) -> SessionContext {
    let ctx = session_with(8, 4, min_group_bytes);
    register_changes(&ctx);
    register_added(&ctx);
    let provider = IcebergCatalogProvider::try_new(Arc::clone(&table.catalog))
        .await
        .expect("provider");
    ctx.register_catalog("ice", Arc::new(provider));
    ctx
}

fn shapes() -> Vec<Shape> {
    let mut shapes = Vec::new();
    for mode in ["copy-on-write", "merge-on-read"] {
        for format in [FormatVersion::V2, FormatVersion::V3] {
            for partitioned in [false, true] {
                shapes.push(Shape {
                    format,
                    partitioned,
                    mode,
                    ..PLAIN
                });
            }
        }
    }
    shapes
}

async fn settled(table: &Fixture, expected: &HashSet<PathBuf>) -> HashSet<PathBuf> {
    let mut found = table.every_file();
    for _ in 0..200 {
        if found == *expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        found = table.every_file();
    }
    found
}

async fn every_call_ended(faults: &Faults, case: &str) {
    let runtime = tokio::runtime::Handle::current().metrics();
    for _ in 0..3000 {
        if runtime.num_alive_tasks() == 0 && faults.open_writers() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "{case}: {} tasks alive and {} writers open thirty seconds after the statement ended",
        runtime.num_alive_tasks(),
        faults.open_writers()
    );
}

async fn fail_at_every_call(statement: Statement, fault: Fault) {
    for (mode, format, partitioned, min_group_bytes) in [
        ("copy-on-write", FormatVersion::V2, false, 1),
        ("copy-on-write", FormatVersion::V3, true, 1),
        ("copy-on-write", FormatVersion::V2, true, TEN_MEBIBYTES),
        ("copy-on-write", FormatVersion::V3, false, TEN_MEBIBYTES),
        ("merge-on-read", FormatVersion::V2, true, 1),
        ("merge-on-read", FormatVersion::V3, false, 1),
    ] {
        if INSERTS.contains(&statement) && (mode != "copy-on-write" || min_group_bytes != 1) {
            continue;
        }
        let shape = Shape {
            format,
            partitioned,
            mode,
            ..PLAIN
        };
        let faults = Faults::default();
        let table = fixture_on(shape, Arc::new(FaultyFactory(faults.clone()))).await;
        let ctx = session_on(&table, min_group_bytes).await;
        let (snapshots, rows) = (table.snapshots().await, table.rows().await);
        let mut before = table.every_file();
        let mut calls = 0;
        loop {
            faults.arm(calls, fault);
            let outcome = tokio::select! {
                outcome = statement.run(&ctx, &table) => Some(outcome),
                () = faults.hung() => None,
            };
            let Some(path) = faults.disarm() else {
                outcome.expect("nothing hung").expect("nothing failed");
                break;
            };
            let case = format!(
                "{statement:?} {} {:?} partitioned={} call {calls} at {path}",
                shape.mode, shape.format, shape.partitioned
            );
            if let Some(outcome) = outcome {
                let error = outcome.expect_err(&case);
                assert!(error.to_string().contains("the storage failed"), "{error}");
                if !path.ends_with(".metadata.json") {
                    assert_eq!(table.every_file(), before, "{case}");
                }
            }
            every_call_ended(&faults, &case).await;
            if path.ends_with(".metadata.json") {
                assert!(table.every_file().is_superset(&before), "{case}");
                before = table.every_file();
            }
            assert_eq!(settled(&table, &before).await, before, "{case}");
            assert_eq!(table.snapshots().await, snapshots, "{case}");
            assert_eq!(table.rows().await, rows, "{case}");
            calls += 1;
        }
        assert!(calls >= 5, "{statement:?} made {calls} calls");
        assert_eq!(table.rows().await, statement.rows(), "{statement:?}");
    }
}

macro_rules! fails_at_every_call {
    ($($name:ident: $statement:ident, $fault:ident;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            fail_at_every_call(Statement::$statement, Fault::$fault).await;
        }
    )*};
}

fails_at_every_call! {
    a_delete_that_cannot_read_leaves_no_file: Delete, FailRead;
    a_delete_that_cannot_write_leaves_no_file: Delete, FailWrite;
    a_delete_cancelled_while_it_writes_leaves_no_file: Delete, HangWrite;
    an_update_that_cannot_read_leaves_no_file: Update, FailRead;
    an_update_that_cannot_write_leaves_no_file: Update, FailWrite;
    an_update_cancelled_while_it_writes_leaves_no_file: Update, HangWrite;
    a_merge_that_cannot_read_leaves_no_file: Merge, FailRead;
    a_merge_that_cannot_write_leaves_no_file: Merge, FailWrite;
    a_merge_cancelled_while_it_writes_leaves_no_file: Merge, HangWrite;
    a_planned_delete_that_cannot_read_leaves_no_file: DeleteIn, FailRead;
    a_planned_delete_that_cannot_write_leaves_no_file: DeleteIn, FailWrite;
    a_planned_delete_cancelled_while_it_writes_leaves_no_file: DeleteIn, HangWrite;
    a_planned_update_that_cannot_read_leaves_no_file: UpdateIn, FailRead;
    a_planned_update_that_cannot_write_leaves_no_file: UpdateIn, FailWrite;
    a_planned_update_cancelled_while_it_writes_leaves_no_file: UpdateIn, HangWrite;
    an_insert_that_cannot_write_leaves_no_file: Insert, FailWrite;
    an_insert_cancelled_while_it_writes_leaves_no_file: Insert, HangWrite;
    an_overwrite_that_cannot_write_leaves_no_file: Overwrite, FailWrite;
    an_overwrite_cancelled_while_it_writes_leaves_no_file: Overwrite, HangWrite;
    an_append_with_options_that_cannot_write_leaves_no_file: Append, FailWrite;
    an_append_with_options_cancelled_while_it_writes_leaves_no_file: Append, HangWrite;
    a_staged_overwrite_that_cannot_write_leaves_no_file: Replace, FailWrite;
    a_staged_overwrite_cancelled_while_it_writes_leaves_no_file: Replace, HangWrite;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_whose_inserts_fail_after_its_updates_were_written_leaves_no_file() {
    for shape in shapes() {
        for min_group_bytes in [1, TEN_MEBIBYTES] {
            let table = fixture(shape).await;
            let before = table.every_file();
            let ctx = session_on(&table, min_group_bytes).await;
            let mut statement = merge("changes");
            let super::merge::InsertAction::Explicit { values_sql, .. } =
                &mut statement.not_matched[0].action
            else {
                panic!("explicit inserts")
            };
            values_sql[1] = "CAST(1 / (s.id - 649) AS VARCHAR)".to_string();
            let error = execute_merge(&ctx, &table.catalog, &statement)
                .await
                .expect_err("the last insert divides by zero");
            assert!(error.to_string().contains("Divide by zero"), "{error}");
            assert_eq!(settled(&table, &before).await, before);
            assert_eq!(table.snapshots().await, 6);
            assert_eq!(table.rows().await, seeded(|id| Some(unchanged(id))));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_whose_last_row_fails_leaves_no_file() {
    for statement in INSERTS {
        for shape in statement.shapes() {
            let table = fixture(shape).await;
            let before = table.every_file();
            let ctx = session_on(&table, 1).await;
            ctx.deregister_table("added").expect("take the rows away");
            let view = "CREATE VIEW added AS SELECT id, CASE WHEN id = 649 THEN \
                        CAST(1 / (id - 649) AS VARCHAR) ELSE v END AS v, part \
                        FROM (SELECT * FROM changes ORDER BY id)";
            sql(&ctx, view).await.expect("view");
            let error = statement
                .run(&ctx, &table)
                .await
                .expect_err("the last row divides by zero");
            assert!(error.to_string().contains("Divide by zero"), "{error}");
            assert_eq!(settled(&table, &before).await, before, "{statement:?}");
            assert_eq!(table.snapshots().await, 6, "{statement:?}");
            assert_eq!(table.rows().await, seeded(|id| Some(unchanged(id))));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Refused,
    Fails,
    Invalid,
    RefusedThenFails,
    LostBeforeLanding,
    LostAfterLanding,
    NeverAfterLanding,
    RivalFirst,
}

#[derive(Debug)]
struct ReplyingCatalog {
    inner: Arc<dyn Catalog>,
    reply: Reply,
    sent: tokio::sync::Notify,
    requests: AtomicUsize,
    root: PathBuf,
    rival: Mutex<Option<TableIdent>>,
    rival_catalog: Arc<dyn Catalog>,
    files_of_rival: Mutex<HashSet<PathBuf>>,
}

fn conflict() -> Error {
    Error::new(ErrorKind::CatalogCommitConflicts, "the commit was refused").with_retryable(true)
}

fn unknown() -> Error {
    Error::new(ErrorKind::CommitStateUnknown, "the reply was lost")
}

#[async_trait]
impl Catalog for ReplyingCatalog {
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
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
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
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        let requests = self.requests.fetch_add(1, Ordering::SeqCst);
        match self.reply {
            Reply::Refused => Err(conflict()),
            Reply::RefusedThenFails if requests == 0 => Err(conflict()),
            Reply::Fails | Reply::RefusedThenFails => {
                Err(Error::new(ErrorKind::Unexpected, "the request failed"))
            }
            Reply::Invalid => Err(Error::new(ErrorKind::DataInvalid, "the request failed")),
            Reply::LostBeforeLanding => Err(unknown()),
            Reply::LostAfterLanding => {
                self.inner.update_table(commit).await?;
                Err(unknown())
            }
            Reply::NeverAfterLanding => {
                self.inner.update_table(commit).await?;
                self.sent.notify_one();
                std::future::pending().await
            }
            Reply::RivalFirst => {
                let rival = self.rival.lock().expect("rival").take();
                if let Some(ident) = rival {
                    let before = files_under(&self.root);
                    let rows = vec![batch(&[13], "rival", |_| 0)];
                    super::append::append(&self.rival_catalog, &ident, rows)
                        .await
                        .expect("the rival commits first");
                    let mut files = files_under(&self.root);
                    files.retain(|path| !before.contains(path));
                    *self.files_of_rival.lock().expect("rival") = files;
                }
                self.inner.update_table(commit).await
            }
        }
    }
}

async fn replying(shape: Shape, reply: Reply) -> (Fixture, Arc<ReplyingCatalog>) {
    replying_in(fixture(shape).await, reply, None).await
}

async fn replying_in(
    mut table: Fixture,
    reply: Reply,
    rival: Option<Arc<dyn Catalog>>,
) -> (Fixture, Arc<ReplyingCatalog>) {
    let properties = [
        ("commit.status-check.num-retries", "0"),
        ("commit.retry.num-retries", "2"),
        ("commit.retry.min-wait-ms", "1"),
        ("commit.retry.max-wait-ms", "2"),
    ]
    .map(|(key, value)| (key.to_string(), value.to_string()));
    let properties = HashMap::from(properties);
    crate::write::table_admin::set_table_properties(
        table.catalog.as_ref(),
        &table.ident,
        &properties,
    )
    .await
    .expect("properties");
    let catalog = Arc::new(ReplyingCatalog {
        inner: Arc::clone(&table.catalog),
        reply,
        sent: tokio::sync::Notify::new(),
        requests: AtomicUsize::new(0),
        root: table.root.clone(),
        rival: Mutex::new(Some(table.ident.clone())),
        rival_catalog: rival.unwrap_or_else(|| Arc::clone(&table.catalog)),
        files_of_rival: Mutex::default(),
    });
    table.catalog = catalog.clone();
    (table, catalog)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_leaves_no_file() {
    for statement in statements().chain([Statement::MetaDelete]) {
        for shape in statement.shapes() {
            let (table, _) = replying(shape, Reply::Refused).await;
            let before = table.every_file();
            let ctx = session_on(&table, 1).await;
            let error = statement.run(&ctx, &table).await.expect_err("refused");
            assert!(error.to_string().contains("refused"), "{error}");
            assert_eq!(table.every_file(), before, "{statement:?}");
            assert_eq!(table.rows().await, seeded(|id| Some(unchanged(id))));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_error_that_proves_no_refusal_keeps_the_files() {
    for reply in [Reply::Fails, Reply::RefusedThenFails, Reply::Invalid] {
        for statement in statements() {
            for shape in statement.shapes() {
                let (table, catalog) = replying(shape, reply).await;
                let before = table.every_file();
                let ctx = session_on(&table, 1).await;
                let error = statement.run(&ctx, &table).await.expect_err("failed");
                assert!(error.to_string().contains("the request failed"), "{error}");
                let expected = usize::from(reply == Reply::RefusedThenFails) + 1;
                assert_eq!(catalog.requests.load(Ordering::SeqCst), expected);
                let after = table.every_file();
                let case = format!("{statement:?} {reply:?}");
                assert!(after.is_superset(&before), "{case}");
                let data = |path: &PathBuf| path.to_string_lossy().contains("/data/");
                let kept = after.difference(&before).filter(|path| data(path)).count();
                assert!(kept > 0, "{case}");
                assert_eq!(table.rows().await, seeded(|id| Some(unchanged(id))));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_that_loses_a_race_in_the_local_catalog_leaves_no_file() {
    for statement in statements() {
        for shape in statement.shapes() {
            let warehouse = TempDir::new().expect("warehouse");
            let root = warehouse.path().to_path_buf();
            let table = fixture_in(shape, warehouse, local_catalog(&root).await).await;
            let rival = local_catalog(&root).await;
            let (table, catalog) = replying_in(table, Reply::RivalFirst, Some(rival)).await;
            let mut expected = table.every_file();
            let ctx = session_on(&table, 1).await;
            let outcome = statement.run(&ctx, &table).await;
            assert!(catalog.requests.load(Ordering::SeqCst) >= 1);
            if INSERTS.contains(&statement) {
                outcome.expect("an insert takes the next version");
                assert_eq!(table.snapshots().await, 8, "{statement:?}");
                table.rows().await;
                continue;
            }
            outcome.expect_err("the append holds the version");
            expected.extend(catalog.files_of_rival.lock().expect("rival").clone());
            assert_eq!(table.every_file(), expected, "{statement:?}");
            assert_eq!(table.snapshots().await, 7, "{statement:?}");
        }
    }
}

async fn local_catalog(root: &std::path::Path) -> Arc<dyn Catalog> {
    let properties = HashMap::from([("metadata-naming".to_string(), "hadoop".to_string())]);
    let caches = CatalogCaches::new(IcebergCacheSettings::default());
    let text = root.to_str().expect("utf-8");
    let opened = hadoop_catalog(text, root, &caches, &properties).await;
    opened.expect("local catalog")
}

fn version_files(table: &Table) -> HashSet<PathBuf> {
    let location = table.metadata_location().expect("location");
    let directory = std::path::Path::new(location).parent().expect("directory");
    std::fs::read_dir(directory)
        .expect("metadata directory")
        .map(|entry| entry.expect("entry").path())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_refused_for_a_version_gap_leaves_no_file() {
    for statement in statements().chain([Statement::MetaDelete]) {
        for shape in statement.shapes() {
            let warehouse = TempDir::new().expect("warehouse");
            let root = warehouse.path().to_path_buf();
            let table = fixture_in(shape, warehouse, local_catalog(&root).await).await;
            let current = table.table().await;
            let location = current.metadata_location().expect("location");
            let version: i32 = location
                .rsplit_once("/v")
                .and_then(|(_, name)| name.strip_suffix(".metadata.json"))
                .and_then(|number| number.parse().ok())
                .expect("a version name");
            let later = location.replace(
                &format!("/v{version}.metadata.json"),
                &format!("/v{}.metadata.json", version + 2),
            );
            std::fs::copy(location, &later).expect("a later version");
            let before = (table.every_file(), version_files(&current));
            let ctx = session_on(&table, 1).await;
            let case = format!("{statement:?} {} {:?}", shape.mode, shape.format);
            let error = statement.run(&ctx, &table).await.expect_err(&case);
            assert!(
                error.to_string().contains("this commit would be lost"),
                "{error}"
            );
            let after = (table.every_file(), version_files(&current));
            assert_eq!(after, before, "{case}");
            assert_eq!(
                table.rows().await,
                seeded(|id| Some(unchanged(id))),
                "{case}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_that_loses_to_a_conflicting_append_leaves_only_the_files_of_the_append() {
    for statement in ROW_LEVEL {
        for shape in statement.shapes() {
            let (table, catalog) = replying(shape, Reply::RivalFirst).await;
            let mut expected = table.every_file();
            let ctx = session_on(&table, 1).await;
            statement.run(&ctx, &table).await.expect_err("conflict");
            assert_eq!(table.snapshots().await, 7, "{statement:?}");
            let files_of_rival = catalog.files_of_rival.lock().expect("rival").clone();
            assert!(files_of_rival.len() >= 3, "{files_of_rival:?}");
            expected.extend(files_of_rival);
            assert_eq!(table.every_file(), expected, "{statement:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_commit_keeps_its_files() {
    for (statement, property) in [
        (Statement::Delete, "write.delete.isolation-level"),
        (Statement::Update, "write.update.isolation-level"),
        (Statement::Merge, "write.merge.isolation-level"),
        (Statement::DeleteIn, "write.delete.isolation-level"),
        (Statement::UpdateIn, "write.update.isolation-level"),
        (Statement::Insert, "write.overwrite.isolation-level"),
        (Statement::Overwrite, "write.overwrite.isolation-level"),
        (Statement::Append, "write.overwrite.isolation-level"),
        (Statement::Replace, "write.overwrite.isolation-level"),
    ] {
        for shape in statement.shapes() {
            let shape = Shape {
                extra: Some((property, "snapshot")),
                ..shape
            };
            let (table, _) = replying(shape, Reply::RivalFirst).await;
            let ctx = session_on(&table, 1).await;
            statement.run(&ctx, &table).await.expect("retried");
            let mut expected = statement.rows();
            if !matches!(statement, Statement::Overwrite | Statement::Replace) {
                expected.push((13, Some("rival13".to_string()), 0));
            }
            expected.sort();
            assert_eq!(table.rows().await, expected, "{statement:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_whose_outcome_is_unknown_keeps_its_files() {
    for statement in statements().chain([Statement::MetaDelete]) {
        for shape in statement.shapes() {
            let (table, _) = replying(shape, Reply::LostAfterLanding).await;
            let ctx = session_on(&table, 1).await;
            statement.run(&ctx, &table).await.expect("found by reload");
            assert_eq!(table.rows().await, statement.rows(), "{statement:?}");

            let (table, _) = replying(shape, Reply::LostBeforeLanding).await;
            let before = table.every_file();
            let ctx = session_on(&table, 1).await;
            statement.run(&ctx, &table).await.expect_err("unknown");
            let after = table.every_file();
            assert!(after.is_superset(&before) && after.len() > before.len());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_a_statement_whose_commit_was_sent_keeps_its_files() {
    for statement in statements().chain([Statement::MetaDelete]) {
        for shape in statement.shapes() {
            let (table, catalog) = replying(shape, Reply::NeverAfterLanding).await;
            let ctx = session_on(&table, 1).await;
            tokio::select! {
                outcome = statement.run(&ctx, &table) => panic!("no reply: {outcome:?}"),
                () = catalog.sent.notified() => {}
            }
            assert_eq!(table.rows().await, statement.rows(), "{statement:?}");
        }
    }
}
