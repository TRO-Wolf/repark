use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, StagedTableTransaction, Transaction};
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

use super::HadoopCatalog;
use crate::catalog::builders::path_catalog;
use crate::catalog::caches::{CatalogCaches, IcebergCacheSettings};
use crate::catalog::session_tables::live_session_catalog_provider;
use crate::write::{commit_staged, staged_publish_table};

mod lookups;
mod lost;
mod races;
#[cfg(unix)]
mod recreated;
mod refused;

struct Bed {
    warehouse: TempDir,
}

struct Opened {
    catalog: Arc<HadoopCatalog>,
    caches: CatalogCaches,
}

impl Bed {
    fn new() -> Self {
        Self {
            warehouse: TempDir::new().expect("warehouse"),
        }
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.warehouse.path().join(relative)
    }

    async fn open(&self) -> Opened {
        let caches = CatalogCaches::new(IcebergCacheSettings::default());
        let root = self.warehouse.path();
        let properties = HashMap::from([("metadata-naming".to_string(), "hadoop".to_string())]);
        let catalog = path_catalog(root.to_str().expect("utf-8"), root, &caches, properties)
            .await
            .expect("catalog");
        Opened {
            catalog: Arc::new(catalog),
            caches,
        }
    }

    async fn catalog(&self) -> Arc<HadoopCatalog> {
        self.open().await.catalog
    }

    async fn with_table(&self) -> Arc<HadoopCatalog> {
        let catalog = self.catalog().await;
        catalog
            .create_namespace(&space("ns"), HashMap::new())
            .await
            .expect("namespace");
        catalog
            .create_table(&space("ns"), creation("t"))
            .await
            .expect("table");
        catalog
    }

    fn versions(&self, table: &str) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(self.path(table).join("metadata"))
            .expect("metadata directory")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .into_string()
                    .expect("name")
            })
            .filter(|name| name.starts_with('v') && name.contains("metadata"))
            .collect();
        names.sort();
        names
    }

    fn hint(&self, table: &str) -> PathBuf {
        self.path(table).join("metadata/version-hint.text")
    }
}

fn space(name: &str) -> NamespaceIdent {
    NamespaceIdent::from_strs(name.split('.')).expect("namespace")
}

fn name(table: &str) -> TableIdent {
    TableIdent::new(space("ns"), table.to_string())
}

fn schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema")
}

fn creation(table: &str) -> TableCreation {
    TableCreation::builder()
        .name(table.to_string())
        .schema(schema())
        .build()
}

async fn set_property(catalog: &dyn Catalog, base: &Table, key: &str) -> iceberg::Result<Table> {
    let transaction = Transaction::new(base);
    let transaction = transaction
        .update_table_properties()
        .set(key.to_string(), "set".to_string())
        .apply(transaction)?;
    transaction.commit(catalog).await
}

async fn property_count(catalog: &dyn Catalog, prefix: &str) -> usize {
    let table = catalog.load_table(&name("t")).await.expect("table");
    let properties = table.metadata().properties();
    properties
        .keys()
        .filter(|key| key.starts_with(prefix))
        .count()
}

fn files_below(root: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).expect("directory") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                pending.push(path);
            } else {
                found.insert(path);
            }
        }
    }
    found
}

fn version_name(table: &Table) -> String {
    let location = table.metadata_location().expect("location");
    location.rsplit('/').next().expect("name").to_string()
}

#[tokio::test]
async fn a_lookup_reads_the_same_files_whatever_the_warehouse_holds() {
    let bed = Bed::new();
    bed.with_table().await;
    let alone = bed.open().await;
    alone.catalog.load_table(&name("t")).await.expect("load");
    let requests = alone.caches.io_stats().total().requests;
    assert!(requests > 0);
    for index in 0..300 {
        let metadata = bed.path(&format!("ns/other{index}/metadata"));
        fs::create_dir_all(&metadata).expect("directory");
        fs::write(metadata.join("v1.metadata.json"), "{}").expect("file");
        fs::create_dir_all(bed.path(&format!("space{index}"))).expect("directory");
    }
    let crowded = bed.open().await;
    crowded.catalog.load_table(&name("t")).await.expect("load");
    assert_eq!(crowded.caches.io_stats().total().requests, requests);
}

#[tokio::test]
async fn a_commit_on_an_old_base_conflicts_and_the_retry_keeps_both_commits() {
    let bed = Bed::new();
    let first = bed.with_table().await;
    let second = bed.catalog().await;
    let old = second.load_table(&name("t")).await.expect("load");
    set_property(first.as_ref(), &old, "first")
        .await
        .expect("first commit");
    let kept = set_property(second.as_ref(), &old, "second")
        .await
        .expect("the retry commits on the newest version");
    assert_eq!(version_name(&kept), "v3.metadata.json");
    for key in ["first", "second"] {
        assert!(kept.metadata().properties().contains_key(key), "{key}");
    }
    assert_eq!(fs::read_to_string(bed.hint("ns/t")).expect("hint"), "3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_catalogs_lose_no_commit() {
    const WRITERS: usize = 4;
    const COMMITS: usize = 25;
    let bed = Bed::new();
    bed.with_table().await;
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let catalog = bed.catalog().await;
        writers.spawn(async move {
            let mut committed = Vec::new();
            for index in 0..COMMITS {
                let key = format!("k{writer}-{index}");
                loop {
                    let base = catalog.load_table(&name("t")).await.expect("load");
                    match set_property(catalog.as_ref(), &base, &key).await {
                        Ok(_) => break,
                        Err(error) => assert!(error.retryable(), "{error}"),
                    }
                }
                committed.push(key);
            }
            committed
        });
    }
    let committed: BTreeSet<String> = writers.join_all().await.into_iter().flatten().collect();
    assert_eq!(committed.len(), WRITERS * COMMITS);
    let reader = bed.catalog().await;
    assert_eq!(property_count(reader.as_ref(), "k").await, committed.len());
    assert_eq!(bed.versions("ns/t").len(), 1 + committed.len());
    let newest = reader.load_table(&name("t")).await.expect("load");
    assert_eq!(
        version_name(&newest),
        format!("v{}.metadata.json", 1 + committed.len())
    );
}

#[tokio::test]
async fn a_table_created_again_elsewhere_is_never_read_from_the_cache() {
    let bed = Bed::new();
    let first = bed.with_table().await;
    let second = bed.catalog().await;
    let old = second.load_table(&name("t")).await.expect("load");
    first.drop_table(&name("t")).await.expect("drop");
    first
        .create_table(&space("ns"), creation("t"))
        .await
        .expect("again");
    let new = second.load_table(&name("t")).await.expect("load");
    assert_eq!(version_name(&old), version_name(&new));
    assert_ne!(old.metadata().uuid(), new.metadata().uuid());
    let refused = set_property(second.as_ref(), &old, "late").await;
    let current = first.load_table(&name("t")).await.expect("load");
    assert_eq!(current.metadata().uuid(), new.metadata().uuid());
    if let Ok(committed) = refused {
        assert_eq!(committed.metadata().uuid(), new.metadata().uuid());
    }
}

#[tokio::test]
async fn the_version_hint_is_read_the_way_iceberg_java_reads_it() {
    let bed = Bed::new();
    let writer = bed.with_table().await;
    for key in ["a", "b"] {
        let base = writer.load_table(&name("t")).await.expect("load");
        set_property(writer.as_ref(), &base, key)
            .await
            .expect("commit");
    }
    let hint = bed.hint("ns/t");
    for text in ["", "not a number", " 3", "3\n", "3\r\n", "1", "2"] {
        fs::write(&hint, text).expect("hint");
        let found = bed.catalog().await.load_table(&name("t")).await;
        assert_eq!(
            version_name(&found.expect(text)),
            "v3.metadata.json",
            "{text:?}"
        );
    }
    for text in ["9", "-1"] {
        fs::write(&hint, text).expect("hint");
        let catalog = bed.catalog().await;
        let refused = catalog.load_table(&name("t")).await.expect_err(text);
        assert!(
            refused.message().starts_with(&format!(
                "Metadata file for version {text} is missing under "
            )),
            "{refused}"
        );
        assert!(catalog.table_exists(&name("t")).await.is_err());
        assert!(catalog.drop_table(&name("t")).await.is_err());
        assert_eq!(bed.versions("ns/t").len(), 3);
    }
    fs::remove_file(&hint).expect("remove");
    let catalog = bed.catalog().await;
    let found = catalog.load_table(&name("t")).await.expect("listing");
    assert_eq!(version_name(&found), "v3.metadata.json");
    set_property(catalog.as_ref(), &found, "c")
        .await
        .expect("commit");
    assert_eq!(fs::read_to_string(&hint).expect("hint"), "4");
    let left: Vec<_> = fs::read_dir(hint.parent().expect("parent"))
        .expect("list")
        .map(|entry| entry.expect("entry").file_name())
        .filter(|name| name.to_string_lossy().contains("tmp"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
async fn half_written_commits_and_other_directories_are_not_versions() {
    let bed = Bed::new();
    let writer = bed.with_table().await;
    let metadata = bed.path("ns/t/metadata");
    for left_over in [
        "0f0e0d0c-0b0a-4908-8706-050403020100.metadata.json",
        ".v2.metadata.json-tmp-0f0e0d0c-0b0a-4908-8706-050403020100",
        "00000-0f0e0d0c-0b0a-4908-8706-050403020100.metadata.json",
    ] {
        fs::write(metadata.join(left_over), "{\"format").expect("write");
    }
    let found = writer.load_table(&name("t")).await.expect("load");
    assert_eq!(version_name(&found), "v1.metadata.json");
    fs::write(metadata.join("v2.metadata.json"), "{\"format").expect("write");
    let broken = writer.load_table(&name("t")).await;
    assert!(broken.is_err());
    assert!(set_property(writer.as_ref(), &found, "k").await.is_err());
    assert_eq!(
        fs::read_to_string(metadata.join("v2.metadata.json")).expect("read"),
        "{\"format"
    );
}

#[tokio::test]
async fn a_commit_into_a_version_gap_is_refused_and_changes_nothing() {
    let bed = Bed::new();
    let writer = bed.with_table().await;
    let first = writer.load_table(&name("t")).await.expect("load");
    let second = set_property(writer.as_ref(), &first, "second")
        .await
        .expect("commit");
    set_property(writer.as_ref(), &second, "third")
        .await
        .expect("commit");
    fs::remove_file(bed.path("ns/t/metadata/v2.metadata.json")).expect("remove");
    fs::write(bed.hint("ns/t"), "1").expect("hint");
    let catalog = bed.catalog().await;
    let read = catalog.load_table(&name("t")).await.expect("load");
    assert_eq!(version_name(&read), "v1.metadata.json");
    let refused = set_property(catalog.as_ref(), &read, "lost")
        .await
        .expect_err("a gap");
    assert!(!refused.retryable());
    let replaced = StagedTableTransaction::begin_replace(&read, creation("t"))
        .await
        .expect("stage")
        .commit(catalog.as_ref())
        .await
        .expect_err("a gap");
    for refused in [refused, replaced] {
        assert!(
            refused.message().contains("this commit would be lost"),
            "{refused}"
        );
    }
    assert_eq!(
        bed.versions("ns/t"),
        ["v1.metadata.json", "v3.metadata.json"]
    );
    assert_eq!(fs::read_to_string(bed.hint("ns/t")).expect("hint"), "1");
}

#[tokio::test]
async fn a_replacement_into_a_version_gap_is_refused_at_the_lost_versions_own_moment() {
    let bed = Bed::new();
    let writer = bed.with_table().await;
    let first = writer.load_table(&name("t")).await.expect("load");
    let second = set_property(writer.as_ref(), &first, "second")
        .await
        .expect("commit");
    set_property(writer.as_ref(), &second, "third")
        .await
        .expect("commit");
    fs::remove_file(bed.path("ns/t/metadata/v2.metadata.json")).expect("remove");
    fs::write(bed.hint("ns/t"), "1").expect("hint");
    let catalog = bed.catalog().await;
    let read = catalog.load_table(&name("t")).await.expect("load");
    let staged = StagedTableTransaction::begin_replace(&read, creation("t"))
        .await
        .expect("stage");
    let moment = staged.table().metadata().last_updated_ms();
    let later = bed.path("ns/t/metadata/v3.metadata.json");
    let mut third: serde_json::Value =
        serde_json::from_slice(&fs::read(&later).expect("read")).expect("metadata");
    for entry in third["metadata-log"].as_array_mut().expect("log") {
        let lost = entry["metadata-file"]
            .as_str()
            .is_some_and(|file| file.ends_with("/v2.metadata.json"));
        if lost {
            entry["timestamp-ms"] = moment.into();
        }
    }
    third["last-updated-ms"] = moment.into();
    fs::write(&later, serde_json::to_vec(&third).expect("bytes")).expect("write");
    let refused = staged.commit(catalog.as_ref()).await.expect_err("a gap");
    assert!(!refused.retryable());
    assert!(
        refused.message().contains("this commit would be lost"),
        "{refused}"
    );
    assert_eq!(
        bed.versions("ns/t"),
        ["v1.metadata.json", "v3.metadata.json"]
    );
    assert_eq!(fs::read_to_string(bed.hint("ns/t")).expect("hint"), "1");
}

#[tokio::test]
async fn a_replacement_with_rows_into_a_version_gap_leaves_no_file() {
    let bed = Bed::new();
    let writer = bed.with_table().await;
    let first = writer.load_table(&name("t")).await.expect("load");
    let second = set_property(writer.as_ref(), &first, "second")
        .await
        .expect("commit");
    set_property(writer.as_ref(), &second, "third")
        .await
        .expect("commit");
    fs::remove_file(bed.path("ns/t/metadata/v2.metadata.json")).expect("remove");
    fs::write(bed.hint("ns/t"), "1").expect("hint");
    let catalog = bed.catalog().await;
    let read = catalog.load_table(&name("t")).await.expect("load");
    let staged = StagedTableTransaction::begin_replace(&read, creation("t"))
        .await
        .expect("stage");
    let before = files_below(&bed.path("ns/t"));
    let rows = races::data_file(&bed.path("ns/t/data/own.parquet"));
    let refused = commit_staged(staged, vec![rows], catalog.as_ref())
        .await
        .expect_err("a gap");
    assert!(
        refused.message().contains("this commit would be lost"),
        "{refused}"
    );
    assert_eq!(files_below(&bed.path("ns/t")), before);
}

#[tokio::test]
async fn a_registered_table_gets_a_first_version_of_its_own() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let source = catalog.load_table(&name("t")).await.expect("load");
    let file = source.metadata_location().expect("location").to_string();
    catalog
        .register_table(&name("copy"), file.clone())
        .await
        .expect("register");
    assert_eq!(bed.versions("ns/copy"), ["v1.metadata.json"]);
    let other = bed.catalog().await;
    let found = other.load_table(&name("copy")).await.expect("load");
    assert_eq!(found.metadata().uuid(), source.metadata().uuid());
    set_property(other.as_ref(), &found, "own")
        .await
        .expect("commit");
    assert_eq!(bed.versions("ns/t"), ["v1.metadata.json"]);
    assert_eq!(bed.versions("ns/copy").len(), 2);
    let again = catalog
        .register_table(&name("copy"), file)
        .await
        .expect_err("exists");
    assert_eq!(again.kind(), ErrorKind::TableAlreadyExists);
}

async fn staged_property(staging: &Table) -> Table {
    let transaction = Transaction::new(staging);
    transaction
        .update_table_properties()
        .set("replaced".to_string(), "yes".to_string())
        .apply(transaction)
        .expect("action")
        .apply_locally()
        .await
        .expect("staged file")
}

#[tokio::test]
async fn a_staged_replacement_takes_the_next_version_exclusively() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let other = bed.catalog().await;
    let base = catalog.load_table(&name("t")).await.expect("load");
    let base_location = base.metadata_location().map(str::to_string);
    let staged = StagedTableTransaction::begin_replace(&base, creation("t"))
        .await
        .expect("stage");
    let staging = staged_publish_table(&staged, true).expect("staging table");
    let first = staged_property(&staging).await;
    let second = staged_property(&staging).await;
    assert_eq!(bed.versions("ns/t"), ["v1.metadata.json"]);
    let unseen = other.load_table(&name("t")).await.expect("load");
    assert_eq!(version_name(&unseen), "v1.metadata.json");
    let published = catalog
        .publish_replace_table(first, base_location.clone())
        .await
        .expect("publish");
    assert_eq!(version_name(&published), "v2.metadata.json");
    let seen = other.load_table(&name("t")).await.expect("load");
    assert!(seen.metadata().properties().contains_key("replaced"));
    let lost = other
        .publish_replace_table(second, base_location)
        .await
        .expect_err("the base moved");
    assert_eq!(lost.kind(), ErrorKind::CatalogCommitConflicts);
    assert!(lost.retryable());
    assert_eq!(
        bed.versions("ns/t"),
        ["v1.metadata.json", "v2.metadata.json"]
    );
}

#[tokio::test]
async fn a_replacement_is_never_staged_under_a_later_version_name() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let base = catalog.load_table(&name("t")).await.expect("load");
    let staged = StagedTableTransaction::begin_replace(&base, creation("t"))
        .await
        .expect("stage");
    let transaction = Transaction::new(staged.table());
    let refused = transaction
        .update_table_properties()
        .set("replaced".to_string(), "yes".to_string())
        .apply(transaction)
        .expect("action")
        .apply_locally()
        .await
        .expect_err("version 2 is next");
    assert!(!refused.retryable());
    assert!(refused.message().contains("v3.metadata.json"), "{refused}");
    assert_eq!(bed.versions("ns/t"), ["v1.metadata.json"]);
}

#[tokio::test]
async fn sessions_resolve_names_without_a_refresh() {
    let bed = Bed::new();
    let opened = bed.catalog().await;
    let context = SessionContext::new();
    let (_, provider) = live_session_catalog_provider(&context, "hc", opened);
    context.register_catalog("hc", provider);
    let missing = context.sql("SELECT * FROM hc.ns.t").await;
    assert!(missing.is_err());
    bed.with_table().await;
    for query in [
        "SELECT * FROM hc.ns.t",
        "SELECT * FROM hc.ns.\"t$snapshots\"",
    ] {
        let frame = context.sql(query).await.expect(query);
        assert!(
            frame
                .collect()
                .await
                .expect(query)
                .iter()
                .all(|batch| batch.num_rows() == 0)
        );
    }
    let provider = context.catalog("hc").expect("catalog");
    assert_eq!(provider.schema_names(), ["ns"]);
    let schema = provider.schema("ns").expect("schema");
    assert_eq!(schema.table_names(), ["t"]);
    assert!(schema.table_exist("t") && schema.table_exist("t$files"));
    assert!(!schema.table_exist("u") && !schema.table_exist("t$other"));
    assert!(schema.table("t$other").await.expect("lookup").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stock_statements_create_and_drop_a_table_on_disk() {
    let bed = Bed::new();
    let context = SessionContext::new();
    let (_, provider) = live_session_catalog_provider(&context, "hc", bed.with_table().await);
    context.register_catalog("hc", provider);
    let create = "CREATE TABLE hc.ns.stock (id BIGINT)";
    context.sql(create).await.expect("create");
    let other = bed.catalog().await;
    assert!(other.table_exists(&name("stock")).await.expect("exists"));
    assert!(context.sql(create).await.is_err());
    context.sql("DROP TABLE hc.ns.stock").await.expect("drop");
    assert!(!other.table_exists(&name("stock")).await.expect("exists"));
    assert!(context.sql("CREATE SCHEMA hc.ns").await.is_err());
    assert!(context.sql("DROP SCHEMA hc.ns").await.is_err());
    assert!(bed.path("ns/t").is_dir());
}

#[tokio::test]
async fn a_stock_schema_lives_in_the_session_until_its_directory_appears() {
    let bed = Bed::new();
    let context = SessionContext::new();
    let (_, provider) = live_session_catalog_provider(&context, "hc", bed.catalog().await);
    context.register_catalog("hc", Arc::clone(&provider));
    assert!(provider.schema("ns").is_none());
    for statement in [
        "CREATE SCHEMA hc.ns",
        "CREATE TABLE hc.ns.t AS SELECT 1 AS id",
    ] {
        context.sql(statement).await.expect(statement);
    }
    assert!(!bed.path("ns").exists());
    assert_eq!(provider.schema_names(), ["ns"]);
    let rows = |context: SessionContext| async move {
        let frame = context.sql("SELECT * FROM hc.ns.t").await.expect("select");
        frame.count().await.expect("count")
    };
    assert_eq!(rows(context.clone()).await, 1);
    assert!(context.sql("DROP SCHEMA hc.ns").await.is_err());
    bed.with_table().await;
    assert_eq!(rows(context.clone()).await, 0);
    context
        .sql("DROP SCHEMA hc.ns CASCADE")
        .await
        .expect("the session schema");
    assert!(bed.path("ns/t").is_dir());
}
