use std::os::unix::fs::MetadataExt;
use std::time::SystemTime;

use datafusion::arrow::array::{Array, Int64Array};

use super::races::{
    Meanwhile, assert_only_the_new_table, drop_and_maybe_create, is_gone, left_behind,
};
use super::*;

const ROUNDS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FourValues {
    dev: u64,
    ino: u64,
    len: u64,
    modified: SystemTime,
}

fn four_values(path: &Path) -> FourValues {
    let found = fs::metadata(path).expect("metadata");
    FourValues {
        dev: found.dev(),
        ino: found.ino(),
        len: found.len(),
        modified: found.modified().expect("time"),
    }
}

fn take_the_four_values(path: &Path, old: FourValues) -> bool {
    let new = four_values(path);
    if (new.dev, new.ino, new.len) != (old.dev, old.ino, old.len) {
        return false;
    }
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open")
        .set_modified(old.modified)
        .expect("time");
    four_values(path) == old
}

#[derive(Clone, Copy, Debug)]
enum Change {
    Commit,
    Replace,
    ReplaceBeside,
}

#[tokio::test]
async fn a_change_prepared_on_a_dropped_table_is_refused_by_a_new_file_with_its_four_values() {
    for change in [Change::Commit, Change::Replace, Change::ReplaceBeside] {
        let bed = Bed::new();
        let catalog = bed.with_table().await;
        for round in 1..=ROUNDS {
            let base = catalog.load_table(&name("t")).await.expect("load");
            let base_location = base.metadata_location().map(str::to_string);
            let version = bed.path("ns/t/metadata/v1.metadata.json");
            let old = four_values(&version);
            let staged = StagedTableTransaction::begin_replace(&base, creation("t"))
                .await
                .expect("stage");
            let staging = match change {
                Change::ReplaceBeside => {
                    Some(staged_publish_table(&staged, true).expect("staging"))
                }
                Change::Commit | Change::Replace => None,
            };
            drop_and_maybe_create(&bed, Meanwhile::Replaced).await;
            if !take_the_four_values(&version, old) && round < ROUNDS {
                continue;
            }
            let published = match change {
                Change::Commit => set_property(catalog.as_ref(), &base, "late").await,
                Change::Replace => staged.commit(catalog.as_ref()).await,
                Change::ReplaceBeside => {
                    let staging = staging.expect("staged before the drop");
                    let replacement = staged_property(&staging).await;
                    catalog
                        .publish_replace_table(replacement, base_location)
                        .await
                }
            };
            let Err(refused) = published else {
                panic!("{change:?} landed on another table of the name, round {round}");
            };
            match change {
                Change::Commit => assert!(
                    refused.message().contains("Table UUID does not match"),
                    "{refused}"
                ),
                Change::Replace | Change::ReplaceBeside => assert!(
                    is_gone(&refused) || refused.kind() == ErrorKind::CatalogCommitConflicts,
                    "{refused}"
                ),
            }
            assert_only_the_new_table(&bed, Meanwhile::Replaced).await;
            let staging_files = left_behind(&bed)
                .into_iter()
                .filter(|path| path.contains("-tmp-") || path.contains("/00000-"))
                .count();
            assert_eq!(staging_files, 0, "{change:?}");
            break;
        }
    }
}

fn session(catalog: Arc<HadoopCatalog>) -> SessionContext {
    let context = SessionContext::new();
    let (_, provider) = live_session_catalog_provider(&context, "hc", catalog);
    context.register_catalog("hc", provider);
    context
}

async fn run(context: &SessionContext, statement: &str) {
    context
        .sql(statement)
        .await
        .expect(statement)
        .collect()
        .await
        .expect(statement);
}

async fn answer(context: &SessionContext) -> (Vec<String>, Vec<i64>) {
    let query = "SELECT * FROM hc.ns.t";
    let frame = context.sql(query).await.expect(query);
    let fields = frame
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut values = Vec::new();
    for batch in frame.collect().await.expect(query) {
        let column = batch.column(0);
        let numbers = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("bigint");
        values.extend((0..numbers.len()).map(|row| numbers.value(row)));
    }
    (fields, values)
}

async fn create_with_a_row(writer: &SessionContext, (column, value): (&str, i64)) {
    run(writer, &format!("CREATE TABLE hc.ns.t ({column} BIGINT)")).await;
    run(writer, &format!("INSERT INTO hc.ns.t VALUES ({value})")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_holds_the_dropped_table_in_its_cache_reads_the_new_one() {
    let tables = [("id", 1), ("nr", 2)];
    let bed = Bed::new();
    let opened = bed.catalog().await;
    opened
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    let reader = session(opened);
    let writer = session(bed.catalog().await);
    let version = bed.path("ns/t/metadata/v2.metadata.json");
    create_with_a_row(&writer, tables[0]).await;
    for round in 1..=ROUNDS {
        let (column, value) = tables[(round - 1) % 2];
        let held = (vec![column.to_string()], vec![value]);
        assert_eq!(answer(&reader).await, held, "round {round}");
        let old = four_values(&version);
        run(&writer, "DROP TABLE hc.ns.t").await;
        let (column, value) = tables[round % 2];
        create_with_a_row(&writer, (column, value)).await;
        if take_the_four_values(&version, old) || round == ROUNDS {
            let new = (vec![column.to_string()], vec![value]);
            assert_eq!(answer(&reader).await, new, "round {round}");
            break;
        }
    }
}
