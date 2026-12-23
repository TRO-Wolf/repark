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

use repark_iceberg_catalog::catalog::Catalog;
use repark_iceberg_catalog::catalog::memory::fixtures::{
    create_namespace, create_table_with_namespace, new_memory_catalog, simple_table_schema,
};
use repark_iceberg_error::ErrorKind;
use repark_iceberg_format::catalog::{NamespaceIdent, TableCreation, TableIdent};
use repark_iceberg_format::spec::TableMetadataBuilder;
use repark_iceberg_io::FileIO;
use repark_iceberg_scan::table::Table;
use tempfile::TempDir;

use crate::transaction::{ApplyTransactionAction, Transaction};

#[tokio::test]
async fn test_update_table() {
    let catalog = new_memory_catalog().await;

    let table = create_table_with_namespace(&catalog).await;

    // Assert the table doesn't contain the update yet
    assert!(!table.metadata().properties().contains_key("key"));

    // Update table metadata
    let tx = Transaction::new(&table);
    let updated_table = tx
        .update_table_properties()
        .set("key".to_string(), "value".to_string())
        .apply(tx)
        .unwrap()
        .commit(&catalog)
        .await
        .unwrap();

    assert_eq!(
        updated_table.metadata().properties().get("key").unwrap(),
        "value"
    );

    assert_eq!(table.identifier(), updated_table.identifier());
    assert_eq!(table.metadata().uuid(), updated_table.metadata().uuid());
    // `last_updated_ms` is millisecond-precision wall-clock; a fast update can land in the same
    // millisecond as table creation, so this must be `<=` (strict `<` is flaky under parallel
    // test load). That an update actually occurred is asserted via the metadata-log growth below.
    assert!(table.metadata().last_updated_ms() <= updated_table.metadata().last_updated_ms());
    assert_ne!(table.metadata_location(), updated_table.metadata_location());

    assert!(table.metadata().metadata_log().len() < updated_table.metadata().metadata_log().len());
}

#[tokio::test]
async fn test_update_table_fails_if_table_doesnt_exist() {
    let catalog = new_memory_catalog().await;

    let namespace_ident = NamespaceIdent::new("a".into());
    create_namespace(&catalog, &namespace_ident).await;

    // This table is not known to the catalog.
    let table_ident = TableIdent::new(namespace_ident, "test".to_string());
    let table = build_table(table_ident);

    let tx = Transaction::new(&table);
    let err = tx
        .update_table_properties()
        .set("key".to_string(), "value".to_string())
        .apply(tx)
        .unwrap()
        .commit(&catalog)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TableNotFound);
}

fn build_table(ident: TableIdent) -> Table {
    let file_io = FileIO::new_with_fs();

    let temp_dir = TempDir::new().unwrap();
    let location = temp_dir.path().to_str().unwrap().to_string();

    let table_creation = TableCreation::builder()
        .name(ident.name().to_string())
        .schema(simple_table_schema())
        .location(location)
        .build();
    let metadata = TableMetadataBuilder::from_table_creation(table_creation)
        .unwrap()
        .build()
        .unwrap()
        .metadata;

    Table::builder()
        .identifier(ident)
        .metadata(metadata)
        .file_io(file_io)
        .build()
        .unwrap()
}

// RISK: a stale transaction must RECOVER end-to-end. Two `Transaction`s start from the same base
// table; the first commits, then the second commits. The transaction's `do_commit` reloads the
// (now-advanced) base before building its `TableCommit`, so the location-CAS passes against the
// refreshed base and the second commit lands on TOP of the winner — refresh-and-retry resilience
// through the real commit machinery, not a silent last-write-win. Both properties survive.
#[tokio::test]
async fn test_table_two_transactions_from_same_base_both_land_via_refresh() {
    let catalog = new_memory_catalog().await;
    let table = create_table_with_namespace(&catalog).await;

    // First transaction commits a property.
    let tx_first = Transaction::new(&table);
    let after_first = tx_first
        .update_table_properties()
        .set("first".to_string(), "1".to_string())
        .apply(tx_first)
        .unwrap()
        .commit(&catalog)
        .await
        .unwrap();
    assert_eq!(
        after_first.metadata().properties().get("first").unwrap(),
        "1"
    );

    // Second transaction is built from the STALE original `table` handle, but its `do_commit`
    // refreshes to the winner's base before committing — so it succeeds and the first property
    // is preserved (the refresh re-applied on top of the winner, no clobber).
    let tx_second = Transaction::new(&table);
    let after_second = tx_second
        .update_table_properties()
        .set("second".to_string(), "2".to_string())
        .apply(tx_second)
        .unwrap()
        .commit(&catalog)
        .await
        .unwrap();
    assert_eq!(
        after_second.metadata().properties().get("second").unwrap(),
        "2"
    );

    // Both writes survive end-to-end — the second did not last-write-win over the first.
    let loaded = catalog.load_table(table.identifier()).await.unwrap();
    assert_eq!(loaded.metadata().properties().get("first").unwrap(), "1");
    assert_eq!(loaded.metadata().properties().get("second").unwrap(), "2");
}
