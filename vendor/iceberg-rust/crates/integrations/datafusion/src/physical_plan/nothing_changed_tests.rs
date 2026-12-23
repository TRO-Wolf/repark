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


use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::execution::config::SessionConfig;
use datafusion::physical_plan::collect;
use datafusion::prelude::{Expr, SessionContext, col, lit};
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{FormatVersion, NestedField, Operation, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit,
    TableCreation, TableIdent,
};
use tempfile::TempDir;

use super::CommitWhenNothingChanges;
use crate::IcebergCatalogProvider;
use crate::table::IcebergTableProvider;

#[derive(Debug)]
struct RefusingCatalog {
    inner: Arc<dyn Catalog>,
}

#[async_trait]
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

    async fn update_table(&self, _commit: TableCommit) -> iceberg::Result<Table> {
        Err(Error::new(
            ErrorKind::CatalogCommitConflicts,
            "requirement failed: the table changed",
        ))
    }
}

struct Fixture {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    root: PathBuf,
    _warehouse: TempDir,
}

#[derive(Clone, Copy)]
enum Statement {
    Delete,
    Update,
}

async fn fixture(mode: &str) -> Fixture {
    let warehouse = TempDir::new().unwrap();
    let path = warehouse.path().to_str().unwrap().to_string();
    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path.clone())]),
            )
            .await
            .unwrap(),
    );
    let namespace = NamespaceIdent::new("ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .unwrap();
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "v", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .name("t".to_string())
                .location(format!("{path}/t"))
                .schema(schema)
                .format_version(FormatVersion::V2)
                .properties(HashMap::from([
                    ("write.delete.mode".to_string(), mode.to_string()),
                    ("write.update.mode".to_string(), mode.to_string()),
                ]))
                .build(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_catalog(
        "catalog",
        Arc::new(IcebergCatalogProvider::try_new(catalog.clone()).await.unwrap()),
    );
    ctx.sql("INSERT INTO catalog.ns.t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    Fixture {
        catalog,
        ident: TableIdent::new(namespace, "t".to_string()),
        root: PathBuf::from(format!("{path}/t")),
        _warehouse: warehouse,
    }
}

fn session(asked: bool) -> SessionContext {
    let config = SessionConfig::new();
    let config = if asked {
        config.with_extension(Arc::new(CommitWhenNothingChanges))
    } else {
        config
    };
    SessionContext::new_with_config(config)
}

fn files(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

fn data_files(root: &Path) -> Vec<PathBuf> {
    files(&root.join("data"))
}

async fn run(
    catalog: Arc<dyn Catalog>,
    statement: Statement,
    filters: Vec<Expr>,
    asked: bool,
) -> datafusion::common::Result<u64> {
    let provider =
        IcebergTableProvider::try_new(catalog, NamespaceIdent::new("ns".to_string()), "t")
            .await
            .unwrap();
    let ctx = session(asked);
    let state = ctx.state();
    let plan = match statement {
        Statement::Delete => provider.delete_from(&state, filters).await?,
        Statement::Update => {
            provider
                .update(&state, vec![("v".to_string(), lit("z"))], filters)
                .await?
        }
    };
    let batches = collect(plan, ctx.task_ctx()).await?;
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
        .unwrap()
        .value(0);
    Ok(counts)
}

async fn snapshots(fixture: &Fixture) -> (usize, Option<Operation>) {
    let table = fixture.catalog.load_table(&fixture.ident).await.unwrap();
    let metadata = table.metadata();
    (
        metadata.snapshots().count(),
        metadata
            .current_snapshot()
            .map(|snapshot| snapshot.summary().operation.clone()),
    )
}

#[tokio::test]
async fn a_statement_that_changes_nothing_commits_an_empty_overwrite_when_the_session_asks() {
    for mode in ["copy-on-write", "merge-on-read"] {
        for statement in [Statement::Delete, Statement::Update] {
            let fixture = fixture(mode).await;
            let before = data_files(&fixture.root);
            let changed = run(
                fixture.catalog.clone(),
                statement,
                vec![col("id").eq(lit(99))],
                true,
            )
            .await
            .unwrap();
            assert_eq!(changed, 0);
            assert_eq!(snapshots(&fixture).await, (2, Some(Operation::Overwrite)));
            assert_eq!(data_files(&fixture.root), before, "{mode}");
        }
    }
}

#[tokio::test]
async fn a_statement_that_changes_nothing_commits_nothing_unless_the_session_asks() {
    for mode in ["copy-on-write", "merge-on-read"] {
        for statement in [Statement::Delete, Statement::Update] {
            let fixture = fixture(mode).await;
            let before = files(&fixture.root);
            let changed = run(
                fixture.catalog.clone(),
                statement,
                vec![col("id").eq(lit(99))],
                false,
            )
            .await
            .unwrap();
            assert_eq!(changed, 0);
            assert_eq!(snapshots(&fixture).await, (1, Some(Operation::Append)));
            assert_eq!(files(&fixture.root), before, "{mode}");
        }
    }
}

#[tokio::test]
async fn a_refused_empty_commit_leaves_no_file() {
    for mode in ["copy-on-write", "merge-on-read"] {
        for statement in [Statement::Delete, Statement::Update] {
            let fixture = fixture(mode).await;
            let before = files(&fixture.root);
            let refusing: Arc<dyn Catalog> = Arc::new(RefusingCatalog {
                inner: fixture.catalog.clone(),
            });
            let error = run(refusing, statement, vec![col("id").eq(lit(99))], true)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("the table changed"), "{error}");
            assert_eq!(snapshots(&fixture).await, (1, Some(Operation::Append)));
            assert_eq!(files(&fixture.root), before, "{mode}");
        }
    }
}

#[tokio::test]
async fn a_statement_that_changes_rows_commits_once() {
    let fixture = fixture("copy-on-write").await;
    let changed = run(
        fixture.catalog.clone(),
        Statement::Delete,
        vec![col("id").eq(lit(2))],
        true,
    )
    .await
    .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(snapshots(&fixture).await.0, 2);
}
