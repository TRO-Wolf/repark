use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use iceberg::spec::FormatVersion;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};
use iceberg_datafusion::IcebergCatalogProvider;

use super::faulty_storage_tests::{Fault, Faults, FaultyFactory};
use super::merge::execute_merge;
use super::row_level_tests::{
    Fixture, PLAIN, Row, Shape, batch, files_under, fixture, fixture_on, merge, merged,
    register_changes, seeded, session_with, unchanged,
};

const TEN_MEBIBYTES: usize = 10 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Statement {
    Delete,
    Update,
    Merge,
    DeleteIn,
    UpdateIn,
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
        }
    }

    fn rows(self) -> Vec<Row> {
        match self {
            Self::Delete | Self::DeleteIn => seeded(|id| (id % 10 != 3).then(|| unchanged(id))),
            Self::Merge => merged(),
            Self::Update | Self::UpdateIn => {
                let mut rows = merged();
                rows.retain(|row| row.0 < 600);
                rows
            }
        }
    }
}

async fn sql(ctx: &SessionContext, statement: &str) -> Result<()> {
    ctx.sql(statement).await?.collect().await.map(|_| ())
}

async fn session_on(table: &Fixture, min_group_bytes: usize) -> SessionContext {
    let ctx = session_with(8, 4, min_group_bytes);
    register_changes(&ctx);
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
    for _ in 0..200 {
        if table.every_file() == *expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    table.every_file()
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
            }
            if fault == Fault::HangWrite && path.ends_with(".metadata.json") {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Refused,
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
    root: PathBuf,
    rival: Mutex<Option<TableIdent>>,
    files_of_rival: Mutex<HashSet<PathBuf>>,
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
        match self.reply {
            Reply::Refused => Err(Error::new(ErrorKind::DataInvalid, "the commit was refused")),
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
                    super::append::append(&self.inner, &ident, rows)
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
    let mut table = fixture(shape).await;
    let properties = HashMap::from([(
        "commit.status-check.num-retries".to_string(),
        "0".to_string(),
    )]);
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
        root: table.root.clone(),
        rival: Mutex::new(Some(table.ident.clone())),
        files_of_rival: Mutex::default(),
    });
    table.catalog = catalog.clone();
    (table, catalog)
}

const STATEMENTS: [Statement; 5] = [
    Statement::Delete,
    Statement::Update,
    Statement::Merge,
    Statement::DeleteIn,
    Statement::UpdateIn,
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_leaves_no_file() {
    for statement in STATEMENTS {
        for shape in shapes() {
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
async fn a_commit_that_loses_to_a_conflicting_append_leaves_only_the_files_of_the_append() {
    for statement in STATEMENTS {
        for shape in shapes() {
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
    ] {
        for shape in shapes() {
            let shape = Shape {
                extra: Some((property, "snapshot")),
                ..shape
            };
            let (table, _) = replying(shape, Reply::RivalFirst).await;
            let ctx = session_on(&table, 1).await;
            statement.run(&ctx, &table).await.expect("retried");
            let mut expected = statement.rows();
            expected.push((13, Some("rival13".to_string()), 0));
            expected.sort();
            assert_eq!(table.rows().await, expected, "{statement:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_whose_outcome_is_unknown_keeps_its_files() {
    for statement in STATEMENTS {
        for shape in shapes() {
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
    for statement in STATEMENTS {
        for shape in shapes() {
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
