// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use repark_iceberg_error::ErrorKind;
use repark_iceberg_format::spec::{NestedField, PrimitiveType, Schema, Type};
use repark_iceberg_io::LocalFsStorageFactory;
use repark_iceberg_io::counting_storage::CountingStorageFactory;
use repark_iceberg_io::io_stats::IcebergIoCounters;
use repark_iceberg_io::location::file_io_from;
use repark_iceberg_read::arrow::ParquetFooterCache;
use repark_iceberg_scan::table::Table;
use tempfile::TempDir;

use super::{HadoopCatalog, TableStorageFactory};
use crate::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use crate::catalog::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent, TableMetadataCache,
};

#[cfg(unix)]
mod drops;

struct Bed {
    warehouse: TempDir,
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

    async fn catalog(&self) -> Arc<HadoopCatalog> {
        let root = self.warehouse.path();
        let warehouse = root.to_str().expect("utf-8");
        let counters = Arc::new(IcebergIoCounters::new());
        let properties = HashMap::from([("metadata-naming".to_string(), "hadoop".to_string())]);
        let factory = Arc::new(CountingStorageFactory::new(
            Arc::new(LocalFsStorageFactory),
            Arc::clone(&counters),
        ));
        let tables =
            CountingStorageFactory::new(Arc::new(TableStorageFactory), Arc::clone(&counters));
        let file_io = file_io_from(Arc::new(tables), &properties);
        let mut view_props = properties.clone();
        view_props.insert(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse.to_string());
        let views = MemoryCatalogBuilder::default()
            .with_storage_factory(factory)
            .load("hadoop", view_props)
            .await
            .expect("views");
        let catalog = HadoopCatalog::new(
            warehouse,
            root,
            Some(Arc::new(TableMetadataCache::with_max_entries(512))),
            33_554_432,
            Some(Arc::new(ParquetFooterCache::with_max_bytes(67_108_864))),
            counters,
            properties,
            file_io,
            views,
        )
        .expect("catalog");
        Arc::new(catalog)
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
