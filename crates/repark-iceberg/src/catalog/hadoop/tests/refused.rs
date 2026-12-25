use datafusion::arrow::array::Int64Array;

use super::*;

async fn insert(session: SessionContext, values: &str) -> datafusion::error::Result<()> {
    let statement = format!("INSERT INTO hc.ns.t VALUES {values}");
    session.sql(&statement).await?.collect().await.map(|_| ())
}

async fn ids(session: &SessionContext) -> Vec<i64> {
    let frame = session
        .sql("SELECT id FROM hc.ns.t ORDER BY id")
        .await
        .expect("select");
    let mut ids = Vec::new();
    for batch in frame.collect().await.expect("rows") {
        let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
        ids.extend(column.expect("ids").iter().flatten());
    }
    ids
}

fn local(location: &str) -> PathBuf {
    PathBuf::from(location.strip_prefix("file:").unwrap_or(location))
}

async fn referenced(table: &Table) -> BTreeSet<PathBuf> {
    let metadata = table.metadata();
    let mut paths: BTreeSet<PathBuf> = metadata
        .metadata_log()
        .iter()
        .map(|entry| local(&entry.metadata_file))
        .chain(table.metadata_location().map(local))
        .collect();
    for snapshot in metadata.snapshots() {
        paths.insert(local(snapshot.manifest_list()));
        let list = snapshot
            .load_manifest_list(table.file_io(), metadata)
            .await
            .expect("manifest list");
        for manifest in list.entries() {
            paths.insert(local(&manifest.manifest_path));
            let loaded = manifest
                .load_manifest(table.file_io())
                .await
                .expect("manifest");
            for entry in loaded.entries() {
                paths.insert(local(entry.data_file().file_path()));
            }
        }
    }
    paths
}

#[tokio::test]
async fn a_replacement_with_rows_whose_version_another_session_took_leaves_no_file() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let read = catalog.load_table(&name("t")).await.expect("load");
    let staged = StagedTableTransaction::begin_replace(&read, creation("t"))
        .await
        .expect("stage");
    let rival = bed.catalog().await;
    let current = rival.load_table(&name("t")).await.expect("load");
    set_property(rival.as_ref(), &current, "rival")
        .await
        .expect("the rival takes the version");
    let before = files_below(&bed.path("ns/t"));
    let rows = races::data_file(&bed.path("ns/t/data/own.parquet"));
    let refused = commit_staged(staged, vec![rows], catalog.as_ref())
        .await
        .expect_err("the version is taken");
    assert_eq!(
        refused.kind(),
        ErrorKind::CatalogCommitConflicts,
        "{refused}"
    );
    assert_eq!(files_below(&bed.path("ns/t")), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_replacement_keeps_every_file_of_the_session_writing_beside_it() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let session = SessionContext::new();
    let (_, provider) = live_session_catalog_provider(&session, "hc", bed.catalog().await);
    session.register_catalog("hc", provider);
    let read = catalog.load_table(&name("t")).await.expect("load");
    let staged = StagedTableTransaction::begin_replace(&read, creation("t"))
        .await
        .expect("stage");
    insert(session.clone(), "(1), (2)")
        .await
        .expect("the other session takes the version");
    let before = files_below(&bed.path("ns/t"));
    let own = bed.path("ns/t/data/own.parquet");
    let rows = races::data_file(&own);
    let beside = tokio::spawn(insert(session.clone(), "(3), (4)"));
    let refused = commit_staged(staged, vec![rows], catalog.as_ref())
        .await
        .expect_err("the version is taken");
    assert_eq!(
        refused.kind(),
        ErrorKind::CatalogCommitConflicts,
        "{refused}"
    );
    beside
        .await
        .expect("the other session")
        .expect("its second insert commits");
    let after = files_below(&bed.path("ns/t"));
    let current = bed
        .catalog()
        .await
        .load_table(&name("t"))
        .await
        .expect("load");
    let referenced = referenced(&current).await;
    assert!(
        after.is_superset(&before),
        "{:?}",
        before.difference(&after)
    );
    assert!(
        after.is_superset(&referenced),
        "{:?}",
        referenced.difference(&after)
    );
    let hint = bed.hint("ns/t");
    let left: Vec<_> = after
        .difference(&before)
        .filter(|path| !referenced.contains(*path) && **path != hint)
        .collect();
    assert!(left.is_empty(), "{left:?}");
    assert!(!own.exists());
    assert_eq!(ids(&session).await, [1, 2, 3, 4]);
}
