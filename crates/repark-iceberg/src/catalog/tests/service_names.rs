use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use iceberg::{Catalog, ErrorKind, TableIdent};
use tempfile::TempDir;

use super::refusing_catalog::{RefusingCatalog, catalog_with, levels};
use crate::catalog::{EncryptionGuardCatalog, ServiceNames};

fn table(namespace: &str, name: &str) -> TableIdent {
    TableIdent::new(levels(namespace), name.to_string())
}

async fn guarded(root: &TempDir, names: ServiceNames) -> (Arc<RefusingCatalog>, Arc<dyn Catalog>) {
    let (refusing, catalog) = catalog_with(root, &["own"]).await;
    let guarded = EncryptionGuardCatalog::install(catalog);
    EncryptionGuardCatalog::follow_names(&guarded, names);
    refusing.take_calls();
    (refusing, guarded)
}

#[tokio::test]
async fn a_branch_name_is_absent_on_either_service_without_a_request() {
    for names in [ServiceNames::Glue, ServiceNames::S3Tables] {
        let root = TempDir::new().expect("tempdir");
        let (refusing, catalog) = guarded(&root, names).await;
        let branch = table("own.t", "branch_b");
        let error = catalog
            .load_table(&branch)
            .await
            .expect_err("no such table");
        assert_eq!(error.kind(), ErrorKind::TableNotFound);
        assert_eq!(error.message(), "Invalid table identifier: own.t.branch_b");
        assert!(!catalog.table_exists(&branch).await.expect("exists"));
        let dropped = catalog.drop_table(&branch).await.expect_err("absent");
        assert_eq!(dropped.kind(), ErrorKind::TableNotFound);
        assert_eq!(refusing.take_calls(), BTreeMap::new(), "{names:?}");
        catalog.load_table(&table("own", "t")).await.expect("plain");
        assert_eq!(refusing.take_calls(), BTreeMap::from([("load_table", 1)]));
    }
}

#[tokio::test]
async fn a_nested_namespace_is_absent_on_s3_tables_without_a_request() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root, ServiceNames::S3Tables).await;
    let nested = levels("own.t");
    assert!(
        !catalog
            .namespace_exists(&nested)
            .await
            .expect("namespace exists")
    );
    let listing = catalog
        .list_tables(&nested)
        .await
        .expect_err("no such namespace");
    assert_eq!(listing.kind(), ErrorKind::NamespaceNotFound);
    assert_eq!(
        listing.message(),
        "No such namespace: NamespaceIdent([\"own\", \"t\"])"
    );
    let loaded = catalog.get_namespace(&nested).await.expect_err("absent");
    assert_eq!(loaded.kind(), ErrorKind::NamespaceNotFound);
    let created = catalog
        .create_namespace(&levels("own.inner"), HashMap::new())
        .await
        .expect_err("refused");
    assert_eq!(created.kind(), ErrorKind::DataInvalid);
    assert!(
        created
            .message()
            .ends_with("hierarchical namespaces are not supported")
    );
    let renamed = catalog
        .rename_table(&table("own", "t"), &table("sc.own", "u"))
        .await
        .expect_err("refused");
    assert_eq!(renamed.kind(), ErrorKind::NamespaceNotFound);
    assert_eq!(refusing.take_calls(), BTreeMap::new());
    assert!(
        catalog
            .table_exists(&table("own", "t"))
            .await
            .expect("still there")
    );
}

#[tokio::test]
async fn glue_leaves_a_nested_namespace_to_its_client() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root, ServiceNames::Glue).await;
    assert!(
        !catalog
            .namespace_exists(&levels("own.t"))
            .await
            .expect("namespace exists")
    );
    assert_eq!(
        refusing.take_calls(),
        BTreeMap::from([("namespace_exists", 1)])
    );
}
