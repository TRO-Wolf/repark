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

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;
use repark_iceberg_catalog::catalog::{Catalog, MockCatalog};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::catalog::TableIdent;
use repark_iceberg_scan::table::Table;

use super::action::occ_scoped_tests::data_file;
use crate::transaction::tests::make_v2_minimal_table_in_catalog;
use crate::transaction::{ApplyTransactionAction, Transaction};

fn refuses_from(memory: Arc<impl Catalog + 'static>, refused_call: u32) -> MockCatalog {
    let mut mock = MockCatalog::new();
    let loads = Arc::clone(&memory);
    mock.expect_load_table()
        .returning_st(move |ident: &TableIdent| {
            let catalog = Arc::clone(&loads);
            let ident = ident.clone();
            Box::pin(async move { catalog.load_table(&ident).await })
        });
    let calls = Arc::new(AtomicU32::new(0));
    mock.expect_update_table().returning_st(move |commit| {
        let catalog = Arc::clone(&memory);
        let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move {
            if call >= refused_call {
                return Err(Error::new(
                    ErrorKind::CatalogCommitConflicts,
                    "another commit came first",
                ));
            }
            catalog.update_table(commit).await
        })
    });
    mock
}

async fn write(table: &Table, name: &str) -> Result<String> {
    let path = format!("{}/data/{name}.parquet", table.metadata().location());
    table
        .file_io()
        .new_output(&path)?
        .write(Bytes::from_static(b"rows"))
        .await?;
    Ok(path)
}

async fn append(catalog: &MockCatalog, table: &Table, path: &str) -> Result<Table> {
    let tx = Transaction::new(table);
    let tx = tx
        .fast_append()
        .add_data_files(vec![data_file(path, 0)])
        .apply(tx)?;
    tx.commit(catalog).await
}

async fn two_commits(catalog: &MockCatalog, table: Table) -> (String, String, Result<Table>) {
    let (table, attempt) = table.begin_write().expect("attempt");
    let first = write(&table, "first").await.expect("first file");
    let landed = append(catalog, &table, &first)
        .await
        .expect("the first commit lands")
        .with_file_io(table.file_io().clone());
    let second = write(&landed, "second").await.expect("second file");
    let outcome = append(catalog, &landed, &second).await;
    (first, second, attempt.finish(outcome).await)
}

async fn live(catalog: &impl Catalog, table: &Table) -> Vec<String> {
    let table = catalog
        .load_table(table.identifier())
        .await
        .expect("reload");
    let mut paths = Vec::new();
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return paths;
    };
    let manifests = snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .expect("manifest list");
    for manifest in manifests.entries() {
        let manifest = manifest
            .load_manifest(table.file_io())
            .await
            .expect("manifest");
        for entry in manifest.entries() {
            if entry.is_alive() {
                paths.push(entry.file_path().to_string());
            }
        }
    }
    paths
}

#[tokio::test]
async fn a_refused_commit_after_a_landed_one_deletes_only_its_own_files() {
    let memory = Arc::new(new_memory_catalog().await);
    let table = make_v2_minimal_table_in_catalog(memory.as_ref()).await;
    let catalog = refuses_from(Arc::clone(&memory), 2);
    let (first, second, outcome) = two_commits(&catalog, table.clone()).await;
    let error = outcome.expect_err("the second commit is refused");
    assert_eq!(error.kind(), ErrorKind::CatalogCommitConflicts);
    assert_eq!(live(memory.as_ref(), &table).await, std::slice::from_ref(&first));
    assert!(table.file_io().exists(&first).await.expect("exists"));
    assert!(!table.file_io().exists(&second).await.expect("exists"));
}

#[tokio::test]
async fn a_statement_that_fails_after_a_landed_commit_keeps_the_files_of_that_commit() {
    let memory = Arc::new(new_memory_catalog().await);
    let table = make_v2_minimal_table_in_catalog(memory.as_ref()).await;
    let catalog = refuses_from(Arc::clone(&memory), u32::MAX);
    let (table, attempt) = table.begin_write().expect("attempt");
    let first = write(&table, "first").await.expect("first file");
    let landed = append(&catalog, &table, &first)
        .await
        .expect("the commit lands")
        .with_file_io(table.file_io().clone());
    let later = write(&landed, "later").await.expect("later file");
    let failed: std::result::Result<(), &str> = Err("a later step failed");
    assert_eq!(attempt.finish(failed).await, failed);
    assert!(table.file_io().exists(&first).await.expect("exists"));
    assert!(!table.file_io().exists(&later).await.expect("exists"));
}

#[tokio::test]
async fn two_landed_commits_in_one_attempt_keep_every_file() {
    let memory = Arc::new(new_memory_catalog().await);
    let table = make_v2_minimal_table_in_catalog(memory.as_ref()).await;
    let catalog = refuses_from(Arc::clone(&memory), u32::MAX);
    let (first, second, outcome) = two_commits(&catalog, table.clone()).await;
    outcome.expect("both commits land");
    let mut kept = live(memory.as_ref(), &table).await;
    kept.sort();
    assert_eq!(kept, [first.clone(), second.clone()]);
    assert!(table.file_io().exists(&first).await.expect("exists"));
    assert!(table.file_io().exists(&second).await.expect("exists"));
}
