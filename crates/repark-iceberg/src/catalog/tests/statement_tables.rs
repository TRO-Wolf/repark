use std::collections::BTreeMap;
use std::sync::Arc;

use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

use super::refusing_catalog::{RefusingCatalog, catalog_with, id_schema};
use crate::catalog::EncryptionGuardCatalog;
use crate::catalog::session_tables::{
    StatementTables, TableHandle, enter_spanning_statement, enter_statement, notice, take_notices,
};

fn own(name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new("own".to_string()), name.to_string())
}

async fn guarded(root: &TempDir) -> (Arc<RefusingCatalog>, Arc<dyn Catalog>) {
    let (refusing, catalog) = catalog_with(root, &["own"]).await;
    let guarded = EncryptionGuardCatalog::install(catalog);
    refusing.take_calls();
    (refusing, guarded)
}

fn calls(pairs: &[(&'static str, usize)]) -> BTreeMap<&'static str, usize> {
    pairs.iter().copied().collect()
}

#[tokio::test]
async fn a_statement_loads_each_table_once() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root).await;
    let _statement = enter_statement(StatementTables::new());
    let first = catalog.load_table(&own("t")).await.expect("first load");
    let again = catalog.load_table(&own("t")).await.expect("second load");
    assert!(catalog.table_exists(&own("t")).await.expect("exists"));
    assert_eq!(first.metadata_location(), again.metadata_location());
    assert_eq!(refusing.take_calls(), calls(&[("load_table", 1)]));
}

#[tokio::test]
async fn without_a_statement_every_load_asks_the_catalog() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root).await;
    catalog.load_table(&own("t")).await.expect("first load");
    catalog.load_table(&own("t")).await.expect("second load");
    assert_eq!(refusing.take_calls(), calls(&[("load_table", 2)]));
}

#[tokio::test]
async fn a_fresh_load_asks_the_catalog_inside_a_statement() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root).await;
    let _statement = enter_statement(StatementTables::new());
    catalog.load_table(&own("t")).await.expect("planning load");
    iceberg::fresh_load(catalog.load_table(&own("t")))
        .await
        .expect("fresh load");
    assert_eq!(refusing.take_calls(), calls(&[("load_table", 2)]));
}

#[tokio::test]
async fn a_commit_reloads_the_table_and_drops_the_handle() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root).await;
    let _statement = enter_statement(StatementTables::new());
    let planned = catalog.load_table(&own("t")).await.expect("planning load");
    let tx = Transaction::new(&planned);
    let tx = tx
        .update_table_properties()
        .set("written".to_string(), "yes".to_string())
        .apply(tx)
        .expect("apply");
    let committed = tx.commit(catalog.as_ref()).await.expect("commit");
    let after = catalog
        .load_table(&own("t"))
        .await
        .expect("load after the commit");
    assert_eq!(after.metadata_location(), committed.metadata_location());
    assert_ne!(after.metadata_location(), planned.metadata_location());
    assert_eq!(
        after
            .metadata()
            .properties()
            .get("written")
            .map(String::as_str),
        Some("yes")
    );
    assert_eq!(refusing.take_calls(), calls(&[("load_table", 3)]));
}

#[tokio::test]
async fn an_absent_table_is_asked_for_once_and_found_once_created() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root).await;
    let _statement = enter_statement(StatementTables::new());
    assert!(!catalog.table_exists(&own("made")).await.expect("exists"));
    let absent = catalog
        .load_table(&own("made"))
        .await
        .expect_err("the statement saw it absent");
    assert_eq!(absent.kind(), ErrorKind::TableNotFound);
    assert!(!catalog.table_exists(&own("made")).await.expect("exists"));
    assert_eq!(refusing.take_calls(), calls(&[("table_exists", 1)]));
    let creation = TableCreation::builder()
        .name("made".to_string())
        .location(format!("{}/own/made", root.path().display()))
        .schema(id_schema())
        .build();
    let created = catalog
        .create_table(&NamespaceIdent::new("own".to_string()), creation)
        .await
        .expect("create");
    let found = catalog
        .load_table(&own("made"))
        .await
        .expect("load the created table");
    assert_eq!(found.metadata_location(), created.metadata_location());
    assert_eq!(refusing.take_calls(), calls(&[]));
}

#[tokio::test]
async fn a_statement_that_spans_calls_loads_on_its_existence_check() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = guarded(&root).await;
    let _statement = enter_statement(StatementTables::spanning());
    assert!(catalog.table_exists(&own("t")).await.expect("exists"));
    catalog.load_table(&own("t")).await.expect("load");
    assert_eq!(refusing.take_calls(), calls(&[("load_table", 1)]));
}

#[tokio::test]
async fn the_handle_names_the_table_by_values_only() {
    let root = TempDir::new().expect("tempdir");
    let (_, catalog) = guarded(&root).await;
    let table = catalog.load_table(&own("t")).await.expect("load");
    let handle = TableHandle::of("ice", &table).expect("a loaded table has a location");
    assert_eq!(handle.catalog, "ice");
    assert_eq!(handle.ident, own("t"));
    assert_eq!(
        Some(handle.metadata_location.as_str()),
        table.metadata_location()
    );
    assert_eq!(handle.snapshot_id, table.metadata().current_snapshot_id());
    assert_eq!(handle.table_uuid, table.metadata().uuid());
    assert!(handle.names(&table));
    let tx = Transaction::new(&table);
    let tx = tx
        .update_table_properties()
        .set("written".to_string(), "yes".to_string())
        .apply(tx)
        .expect("apply");
    let committed = tx.commit(catalog.as_ref()).await.expect("commit");
    assert!(!handle.names(&committed));
}

#[test]
fn a_notice_is_delivered_once() {
    let _queue = super::NOTICE_QUEUE.blocking_lock();
    let text = "a notice for a_notice_is_delivered_once".to_string();
    notice(text.clone());
    notice(text.clone());
    let delivered = take_notices();
    assert_eq!(delivered.iter().filter(|seen| **seen == text).count(), 1);
    assert!(!take_notices().contains(&text));
}

#[tokio::test]
async fn a_table_the_service_does_not_have_stays_absent_where_the_guard_names_its_place() {
    let root = TempDir::new().expect("tempdir");
    let (refusing, catalog) = catalog_with(&root, &["own"]).await;
    refusing.answer_absence_as_the_service("own");
    let catalog = EncryptionGuardCatalog::install(catalog);
    EncryptionGuardCatalog::locate(&catalog, "table bucket `b`".to_string());
    refusing.take_calls();
    let error = catalog
        .load_table(&own("absent"))
        .await
        .expect_err("absent");
    let text = error.to_string();
    assert!(text.contains("EntityNotFoundException"), "{text}");
    assert!(!text.contains("Cannot load table"), "{text}");
    let _statement = enter_spanning_statement();
    assert!(!catalog.table_exists(&own("absent")).await.expect("exists"));
    assert!(!catalog.table_exists(&own("absent")).await.expect("again"));
    assert_eq!(refusing.take_calls(), calls(&[("load_table", 2)]));
}
