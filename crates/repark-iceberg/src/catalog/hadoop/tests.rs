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

#[cfg(unix)]
mod drops;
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
async fn a_second_catalog_finds_lists_and_loads_the_tables_of_the_first() {
    let bed = Bed::new();
    let first = bed.catalog().await;
    let second = bed.catalog().await;
    assert!(second.list_namespaces(None).await.expect("root").is_empty());
    first
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    assert!(bed.path("ns").is_dir());
    assert_eq!(
        second.list_namespaces(None).await.expect("root"),
        [space("ns")]
    );
    first
        .create_table(&space("ns"), creation("t"))
        .await
        .expect("table");
    assert_eq!(
        second.list_tables(&space("ns")).await.expect("tables"),
        [name("t")]
    );
    assert!(second.table_exists(&name("t")).await.expect("exists"));
    let found = second.load_table(&name("t")).await.expect("load");
    assert_eq!(version_name(&found), "v1.metadata.json");
    first.drop_table(&name("t")).await.expect("drop");
    assert!(!second.table_exists(&name("t")).await.expect("exists"));
    let missing = second.load_table(&name("t")).await.expect_err("dropped");
    assert_eq!(missing.kind(), ErrorKind::TableNotFound);
    let absent = TableIdent::new(space("absent"), "t".to_string());
    let missing = second.load_table(&absent).await.expect_err("no namespace");
    assert_eq!(missing.kind(), ErrorKind::NamespaceNotFound);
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

#[cfg(unix)]
#[tokio::test]
async fn a_lookup_works_where_the_warehouse_cannot_be_listed() {
    use std::os::unix::fs::PermissionsExt;

    let bed = Bed::new();
    bed.with_table().await;
    let closed = [bed.path("ns"), bed.warehouse.path().to_path_buf()];
    for directory in &closed {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o311)).expect("close");
    }
    let catalog = bed.catalog().await;
    let loaded = catalog.load_table(&name("t")).await;
    let exists = catalog.table_exists(&name("t")).await;
    for directory in &closed {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o755)).expect("open");
    }
    assert!(loaded.is_ok(), "{loaded:?}");
    assert!(exists.expect("exists"));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_many_concurrent_creates_wins() {
    let bed = Bed::new();
    let first = bed.catalog().await;
    first
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    let mut creates = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let catalog = bed.catalog().await;
        creates.spawn(async move { catalog.create_table(&space("ns"), creation("t")).await });
    }
    let outcomes = creates.join_all().await;
    let winner = first.load_table(&name("t")).await.expect("load");
    let won: Vec<_> = outcomes.iter().flatten().collect();
    assert_eq!(won.len(), 1);
    assert_eq!(won[0].metadata().uuid(), winner.metadata().uuid());
    for lost in outcomes.iter().filter_map(|outcome| outcome.as_ref().err()) {
        assert_eq!(lost.kind(), ErrorKind::TableAlreadyExists, "{lost}");
    }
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
async fn names_never_leave_the_warehouse() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    for escape in ["../t", "..", ".", "a/b", "a\\b", "", "nul\0"] {
        let table = name(escape);
        for refused in [
            catalog.load_table(&table).await.map(|_| ()),
            catalog.table_exists(&table).await.map(|_| ()),
            catalog.drop_table(&table).await,
            catalog
                .create_table(&space("ns"), creation(escape))
                .await
                .map(|_| ()),
        ] {
            let refused = refused.expect_err(escape);
            assert_eq!(
                refused.kind(),
                ErrorKind::DataInvalid,
                "{escape:?}: {refused}"
            );
        }
        let namespace = NamespaceIdent::new(escape.to_string());
        assert!(catalog.namespace_exists(&namespace).await.is_err());
        assert!(
            catalog
                .create_namespace(&namespace, HashMap::new())
                .await
                .is_err()
        );
    }
    for plain in ["my table", "a.b", "p%20q", "tablé", "T"] {
        catalog
            .create_table(&space("ns"), creation(plain))
            .await
            .expect(plain);
        let other = bed.catalog().await;
        other.load_table(&name(plain)).await.expect(plain);
    }
    assert_eq!(
        catalog.list_tables(&space("ns")).await.expect("list").len(),
        6
    );
}

#[tokio::test]
async fn a_directory_is_listed_as_a_table_when_a_read_would_find_it() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    for directory in [
        "ns/plain",
        "ns/empty/metadata",
        "ns/named/metadata",
        "ns/hint/metadata",
        "ns/gz/metadata",
        "ns/inner/metadata/metadata",
        ".hidden",
    ] {
        fs::create_dir_all(bed.path(directory)).expect("directory");
    }
    fs::write(bed.path("ns/file"), "x").expect("file");
    fs::write(bed.path("root_file"), "x").expect("file");
    fs::write(bed.path("ns/hint/metadata/version-hint.text"), "1").expect("file");
    fs::write(
        bed.path("ns/named/metadata/00000-0f0e0d0c-0b0a-4908-8706-050403020100.metadata.json"),
        "{}",
    )
    .expect("file");
    fs::write(bed.path("ns/gz/metadata/v1.gz.metadata.json"), "{}").expect("file");
    let tables: BTreeSet<String> = catalog
        .list_tables(&space("ns"))
        .await
        .expect("tables")
        .iter()
        .map(|table| table.name().to_string())
        .collect();
    assert_eq!(tables, BTreeSet::from(["gz".to_string(), "t".to_string()]));
    let children: BTreeSet<String> = catalog
        .list_namespaces(Some(&space("ns")))
        .await
        .expect("children")
        .iter()
        .map(|child| child.as_ref().join("."))
        .collect();
    assert_eq!(
        children,
        BTreeSet::from(["ns.inner".to_string(), "ns.plain".to_string()])
    );
    let roots: BTreeSet<String> = catalog
        .list_namespaces(None)
        .await
        .expect("roots")
        .iter()
        .map(|root| root.as_ref().join("."))
        .collect();
    assert_eq!(
        roots,
        BTreeSet::from([".hidden".to_string(), "ns".to_string()])
    );
    for missing in ["plain", "empty", "named", "file"] {
        assert!(!catalog.table_exists(&name(missing)).await.expect(missing));
    }
    assert!(catalog.load_table(&name("hint")).await.is_err());
}

#[tokio::test]
async fn a_namespace_is_a_directory_without_properties() {
    let bed = Bed::new();
    let catalog = bed.catalog().await;
    let own = bed.path("own").to_str().expect("utf-8").to_string();
    for (key, value) in [("comment", "c"), ("a", "b"), ("location", "/elsewhere")] {
        let refused = catalog
            .create_namespace(
                &space("n"),
                HashMap::from([(key.to_string(), value.to_string())]),
            )
            .await
            .expect_err(key);
        assert_eq!(
            refused.message(),
            "Cannot create namespace n: metadata is not supported"
        );
        assert!(!bed.path("n").exists());
    }
    let created = catalog
        .create_namespace(
            &space("own"),
            HashMap::from([("location".to_string(), format!("file://{own}/"))]),
        )
        .await
        .expect("its own directory");
    assert_eq!(created.properties().get("location"), Some(&own));
    let again = catalog
        .create_namespace(&space("own"), HashMap::new())
        .await
        .expect_err("exists");
    assert_eq!(again.kind(), ErrorKind::NamespaceAlreadyExists);
    let refused = catalog
        .update_namespace(&space("own"), HashMap::new())
        .await
        .expect_err("no properties");
    assert_eq!(refused.kind(), ErrorKind::FeatureUnsupported);
}

#[tokio::test]
async fn a_namespace_drop_never_deletes_a_file() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let refused = catalog
        .drop_namespace(&space("ns"))
        .await
        .expect_err("table");
    assert_eq!(refused.kind(), ErrorKind::NamespaceNotEmpty);
    catalog.drop_table(&name("t")).await.expect("drop");
    assert!(!bed.path("ns/t").exists());
    fs::create_dir_all(bed.path("ns/t/metadata")).expect("directory");
    fs::create_dir_all(bed.path("ns/t/data")).expect("directory");
    fs::write(bed.path("ns/t/data/kept.parquet"), "rows").expect("file");
    let refused = catalog
        .drop_namespace(&space("ns"))
        .await
        .expect_err("file");
    assert_eq!(refused.kind(), ErrorKind::NamespaceNotEmpty);
    assert!(refused.message().contains("kept.parquet"), "{refused}");
    assert!(bed.path("ns/t/data/kept.parquet").exists());
    fs::remove_file(bed.path("ns/t/data/kept.parquet")).expect("remove");
    catalog
        .drop_namespace(&space("ns"))
        .await
        .expect("empty directories");
    assert!(!bed.path("ns").exists());
    catalog
        .create_namespace(&space("outer.inner"), HashMap::new())
        .await
        .expect("nested");
    assert!(catalog.drop_namespace(&space("outer")).await.is_err());
    assert!(bed.path("outer/inner").is_dir());
}

#[tokio::test]
async fn a_custom_table_location_is_refused() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let elsewhere = bed.path("elsewhere/u");
    let creation = TableCreation {
        location: Some(elsewhere.to_str().expect("utf-8").to_string()),
        ..creation("u")
    };
    let refused = catalog
        .create_table(&space("ns"), creation)
        .await
        .expect_err("location");
    assert!(
        refused
            .message()
            .starts_with("Cannot set a custom location for a path-based table. Expected "),
        "{refused}"
    );
    assert!(!elsewhere.exists());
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

#[test]
fn only_a_local_directory_is_a_warehouse_to_search() {
    for (warehouse, local) in [
        ("/wh", true),
        ("file:///wh", true),
        ("s3://bucket/wh", false),
        ("s3a://bucket/wh", false),
        ("relative/wh", false),
    ] {
        assert_eq!(super::is_local_warehouse(warehouse), local, "{warehouse}");
    }
    assert!(super::custom_location_refusal(Path::new("/wh/ns/t"), "file:/wh/ns//t/").is_none());
    assert!(super::custom_location_refusal(Path::new("/wh/ns/t"), "/wh/ns/u").is_some());
}
