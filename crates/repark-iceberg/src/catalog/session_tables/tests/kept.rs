use iceberg::transaction::StagedTableTransaction;

use super::*;
use crate::catalog::builders::path_catalog;
use crate::catalog::caches::{CatalogCaches, IcebergCacheSettings};

struct HadoopBed {
    _warehouse: TempDir,
    _context: SessionContext,
    raw: Arc<Counted>,
    session: Arc<dyn Catalog>,
    tables: Arc<SessionTables>,
}

fn plain_creation() -> TableCreation {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("schema");
    TableCreation::builder()
        .name("t".to_string())
        .schema(schema)
        .build()
}

async fn hadoop_bed() -> HadoopBed {
    let warehouse = TempDir::new().expect("warehouse");
    let root = warehouse.path();
    let caches = CatalogCaches::new(IcebergCacheSettings::default());
    let properties = HashMap::from([("metadata-naming".to_string(), "hadoop".to_string())]);
    let raw = Arc::new(Counted::over(Arc::new(
        path_catalog(
            root.to_str().expect("utf-8 path"),
            root,
            &caches,
            properties,
        )
        .await
        .expect("hadoop catalog"),
    )));
    let namespace = NamespaceIdent::new("ns".to_string());
    raw.create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    raw.create_table(&namespace, plain_creation())
        .await
        .expect("create");
    let context = SessionContext::new_with_config(with_session_tables(SessionConfig::new()));
    let guarded = EncryptionGuardCatalog::install(Arc::clone(&raw) as Arc<dyn Catalog>);
    let (session, provider) = session_catalog_provider(&context, "c", guarded)
        .await
        .expect("decorated");
    context.register_catalog("c", provider);
    let tables = context
        .state_ref()
        .read()
        .config()
        .get_extension::<SessionTables>()
        .expect("session tables");
    HadoopBed {
        _warehouse: warehouse,
        _context: context,
        raw,
        session,
        tables,
    }
}

async fn written_data_commit(catalog: &dyn Catalog, table: &Table) -> Table {
    let path = format!(
        "{}/data/f{}.parquet",
        table.metadata().location(),
        table.metadata().snapshots().count()
    );
    table
        .file_io()
        .new_output(&path)
        .expect("a data file")
        .write(Bytes::from_static(b"x"))
        .await
        .expect("write the data file");
    data_commit(catalog, table).await
}

fn answer_kept(tables: &SessionTables, older: &Table, loaded_at: u64) {
    tables.observe("c", &ident(), &HeldTable(older.clone()), loaded_at, false);
}

#[tokio::test]
async fn a_newer_state_wins_when_it_points_at_older_or_other_data() {
    let bed = hadoop_bed().await;
    let created = bed.session.load_table(&ident()).await.expect("load");
    let first = written_data_commit(bed.session.as_ref(), &created).await;
    let second = written_data_commit(bed.session.as_ref(), &first).await;
    let second_loaded_at = bed.tables.epoch("c", &ident());
    let first_snapshot = first.metadata().current_snapshot_id().expect("a snapshot");
    let tx = Transaction::new(&second);
    let tx = tx
        .manage_snapshots()
        .rollback_to(first_snapshot)
        .apply(tx)
        .expect("rollback");
    let rolled = tx.commit(bed.session.as_ref()).await.expect("roll back");
    assert_eq!(
        rolled.metadata().current_snapshot_id(),
        Some(first_snapshot)
    );
    assert_eq!(
        location(bed.tables.current("c", &ident())),
        rolled.metadata_location().map(str::to_string)
    );
    let rolled_loaded_at = bed.tables.epoch("c", &ident());
    answer_kept(&bed.tables, &second, second_loaded_at);
    assert_eq!(
        location(bed.tables.current("c", &ident())),
        rolled.metadata_location().map(str::to_string)
    );
    let replaced = StagedTableTransaction::begin_replace(&rolled, plain_creation())
        .await
        .expect("stage a replace")
        .commit(bed.session.as_ref())
        .await
        .expect("replace");
    assert_eq!(replaced.metadata().uuid(), rolled.metadata().uuid());
    assert_eq!(replaced.metadata().current_snapshot_id(), None);
    assert_eq!(
        location(bed.tables.current("c", &ident())),
        replaced.metadata_location().map(str::to_string)
    );
    answer_kept(&bed.tables, &rolled, rolled_loaded_at);
    assert_eq!(
        location(bed.tables.current("c", &ident())),
        replaced.metadata_location().map(str::to_string)
    );
    bed.raw.drop_table(&ident()).await.expect("drop");
    let created_again = bed
        .raw
        .create_table(&NamespaceIdent::new("ns".to_string()), plain_creation())
        .await
        .expect("create again");
    assert_ne!(created_again.metadata().uuid(), replaced.metadata().uuid());
    assert!(
        replaced
            .metadata()
            .metadata_log()
            .iter()
            .any(|entry| Some(entry.metadata_file.as_str()) == created_again.metadata_location())
    );
    answer_kept(&bed.tables, &created_again, bed.tables.epoch("c", &ident()));
    assert_eq!(
        location(bed.tables.current("c", &ident())),
        created_again.metadata_location().map(str::to_string)
    );
}

#[tokio::test]
async fn a_fresh_load_follows_the_catalog_when_its_pointer_moves_back() {
    let bed = hadoop_bed().await;
    let created = bed.session.load_table(&ident()).await.expect("load");
    let first = written_data_commit(bed.session.as_ref(), &created).await;
    let second = written_data_commit(bed.session.as_ref(), &first).await;
    let first_file = first.metadata_location().expect("a metadata file");
    let version = first_file
        .rsplit_once("/v")
        .and_then(|(_, name)| name.strip_suffix(".metadata.json"))
        .expect("a hadoop metadata file name");
    let newest = second.metadata_location().expect("a metadata file");
    std::fs::remove_file(newest.trim_start_matches("file://")).expect("remove the newest file");
    let hint = format!("{}/metadata/version-hint.text", first.metadata().location());
    std::fs::write(hint.trim_start_matches("file://"), version).expect("point the hint back");
    let loaded = bed.session.load_table(&ident()).await.expect("load");
    assert_eq!(loaded.metadata_location(), Some(first_file));
    assert_eq!(
        location(bed.tables.current("c", &ident())),
        Some(first_file.to_string())
    );
}

fn holds(tables: &SessionTables, table: &Table) -> bool {
    matches!(
        tables.current("c", &ident()),
        Some(TableState::Live(held)) if same_state(held.table(), table)
    )
}

fn lists(newer: &Table, older: &Table) -> bool {
    newer
        .metadata()
        .metadata_log()
        .iter()
        .any(|entry| Some(entry.metadata_file.as_str()) == older.metadata_location())
}

async fn written_states(bed: &HadoopBed, commits: usize) -> Table {
    let mut table = bed.session.load_table(&ident()).await.expect("load");
    for _ in 0..commits {
        table = written_data_commit(bed.session.as_ref(), &table).await;
    }
    table
}

fn metadata_file(table: &Table, name: &str) -> String {
    format!("{}/metadata/{name}", table.metadata().location())
        .trim_start_matches("file://")
        .to_string()
}

fn point_back_to_the_third_state(newest: &Table) {
    assert!(
        newest
            .metadata_location()
            .is_some_and(|location| location.ends_with("/v5.metadata.json"))
    );
    for name in ["v4.metadata.json", "v5.metadata.json"] {
        std::fs::remove_file(metadata_file(newest, name)).expect("remove a newer metadata file");
    }
    std::fs::write(metadata_file(newest, "version-hint.text"), "3").expect("point the hint back");
}

#[tokio::test]
async fn a_kept_table_stays_out_after_another_writer_pushed_it_out_of_a_one_entry_log() {
    let bed = bed_with(&[("write.metadata.previous-versions-max", "1")]).await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Commit);
    let session = Arc::clone(&bed.session);
    let commit = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let statement = StatementTables::new();
    let kept = in_statement(Arc::clone(&statement), bed.session.load_table(&ident()))
        .await
        .expect("a load while the commit is under way");
    gate.open.notify_one();
    let committed = commit.await.expect("the commit");
    let other = data_commit(bed.counted.as_ref(), &committed).await;
    assert!(lists(&committed, &kept));
    assert!(!lists(&other, &kept));
    let fresh = bed
        .session
        .load_table(&ident())
        .await
        .expect("a fresh load");
    assert!(same_state(&fresh, &other));
    let again = in_statement(statement, bed.session.load_table(&ident()))
        .await
        .expect("the statement's next load");
    assert!(same_state(&again, &kept));
    assert!(holds(&tables, &other));
}

#[tokio::test]
async fn a_kept_table_of_a_dropped_table_does_not_come_back_over_the_table_created_after_it() {
    let bed = bed().await;
    let tables = tables(&bed);
    let statement = StatementTables::new();
    let kept = in_statement(Arc::clone(&statement), bed.session.load_table(&ident()))
        .await
        .expect("the statement's load");
    bed.counted
        .drop_table(&ident())
        .await
        .expect("another writer drops the table");
    let created = bed
        .counted
        .create_table(ident().namespace(), plain_creation())
        .await
        .expect("and creates it again");
    assert_ne!(created.metadata().uuid(), kept.metadata().uuid());
    let fresh = bed
        .session
        .load_table(&ident())
        .await
        .expect("a fresh load");
    assert!(same_state(&fresh, &created));
    let again = in_statement(statement, bed.session.load_table(&ident()))
        .await
        .expect("the statement's next load");
    assert!(same_state(&again, &kept));
    assert!(holds(&tables, &created));
}

#[tokio::test]
async fn a_commit_is_recorded_when_a_kept_table_of_a_removed_file_answers_during_it() {
    let bed = hadoop_bed().await;
    let newest = written_states(&bed, 4).await;
    let statement = StatementTables::new();
    let kept = in_statement(Arc::clone(&statement), bed.session.load_table(&ident()))
        .await
        .expect("the statement keeps the newest state");
    assert!(same_state(&kept, &newest));
    point_back_to_the_third_state(&newest);
    let above = Arc::new(Counted::over(Arc::clone(&bed.session)));
    let gate = above.hold(Hold::Commit);
    let writer = Arc::clone(&above);
    let commit = tokio::spawn(async move { written_data_commit(writer.as_ref(), &newest).await });
    gate.reached.notified().await;
    let again = in_statement(statement, bed.session.load_table(&ident()))
        .await
        .expect("the statement's next load during the commit");
    assert!(same_state(&again, &kept));
    gate.open.notify_one();
    let committed = commit.await.expect("the commit");
    assert!(
        committed
            .metadata_location()
            .is_some_and(|location| location.ends_with("/v4.metadata.json"))
    );
    assert!(holds(&bed.tables, &committed));
}

#[tokio::test]
async fn a_commit_is_recorded_over_a_record_whose_log_names_its_rewritten_file() {
    let bed = hadoop_bed().await;
    let newest = written_states(&bed, 4).await;
    let gate = bed.raw.hold(Hold::Load);
    let session = Arc::clone(&bed.session);
    let base = newest.clone();
    let commit = tokio::spawn(async move { written_data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    refresh_load(&bed.session, &ident())
        .await
        .expect("a refresh while the commit loads");
    assert!(holds(&bed.tables, &newest));
    point_back_to_the_third_state(&newest);
    gate.open.notify_one();
    let committed = commit.await.expect("the commit");
    let listed = newest
        .metadata()
        .metadata_log()
        .iter()
        .find(|entry| Some(entry.metadata_file.as_str()) == committed.metadata_location())
        .expect("the newest state's log names the commit's file");
    assert_ne!(listed.timestamp_ms, committed.metadata().last_updated_ms());
    assert!(holds(&bed.tables, &committed));
}

#[tokio::test]
async fn a_commit_result_that_arrives_after_a_later_commits_result_leaves_the_later_one() {
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let first = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let second = set_property(&bed.session, "second").await;
    assert!(holds(&tables, &second));
    gate.open.notify_one();
    let first = first.await.expect("the first commit");
    assert!(lists(&second, &first));
    assert!(holds(&tables, &second));
}

#[tokio::test]
async fn a_spanning_statement_records_the_table_its_existence_check_loaded() {
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let other = data_commit(bed.counted.as_ref(), &base).await;
    let statement = StatementTables::spanning();
    let exists = in_statement(Arc::clone(&statement), bed.session.table_exists(&ident()))
        .await
        .expect("the existence check");
    assert!(exists);
    assert!(holds(&tables, &base));
    let loaded = in_statement(statement, bed.session.load_table(&ident()))
        .await
        .expect("the statement's load");
    assert!(same_state(&loaded, &other));
    assert!(holds(&tables, &other));
}

#[tokio::test]
async fn a_statement_that_created_a_table_does_not_put_the_created_state_back() {
    let bed = bed().await;
    let tables = tables(&bed);
    let named = TableIdent::from_strs(["ns", "u"]).expect("ident");
    let mut creation = plain_creation();
    creation.name = "u".to_string();
    let statement = StatementTables::new();
    let created = in_statement(
        Arc::clone(&statement),
        bed.session.create_table(named.namespace(), creation),
    )
    .await
    .expect("the statement creates the table");
    let other = data_commit(bed.counted.as_ref(), &created).await;
    let fresh = bed.session.load_table(&named).await.expect("a fresh load");
    assert!(same_state(&fresh, &other));
    let again = in_statement(statement, bed.session.load_table(&named))
        .await
        .expect("the statement's next load");
    assert!(same_state(&again, &created));
    assert!(matches!(
        tables.current("c", &named),
        Some(TableState::Live(held)) if same_state(held.table(), &other)
    ));
}

#[tokio::test]
async fn a_register_of_an_earlier_file_after_another_handle_dropped_the_table_is_recorded() {
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let newest = written_states(&bed, 2).await;
    assert!(holds(&bed.tables, &newest));
    assert!(lists(&newest, &first));
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    bed.raw
        .drop_table(&ident())
        .await
        .expect("another handle drops the table");
    let registered = bed
        .session
        .register_table(&ident(), copy.to_str().expect("utf-8 path").to_string())
        .await
        .expect("the session registers the first file");
    assert!(same_state(&registered, &first));
    assert!(holds(&bed.tables, &registered));
}
