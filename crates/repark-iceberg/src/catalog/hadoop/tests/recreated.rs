use std::os::unix::fs::MetadataExt;
use std::time::SystemTime;

use datafusion::arrow::array::{Array, Int64Array};

use super::races::{
    Meanwhile, assert_only_the_new_table, drop_and_maybe_create, is_gone, left_behind,
};
use super::*;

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

struct Dropped {
    version: PathBuf,
    kept: PathBuf,
    old: FourValues,
    _holder: TempDir,
}

impl Dropped {
    fn keep(bed: &Bed, version: &str) -> Self {
        let version = bed.path(version);
        let beside = bed.warehouse.path().parent().expect("parent");
        let holder = TempDir::new_in(beside).expect("holder");
        let kept = holder.path().join("dropped.metadata.json");
        fs::hard_link(&version, &kept).expect("a second link");
        Self {
            old: four_values(&version),
            version,
            kept,
            _holder: holder,
        }
    }

    fn lend_its_values_to_the_new_file(self) {
        let new = fs::read(&self.version).expect("the new version file");
        assert_eq!(
            four_values(&self.version).len,
            self.old.len,
            "the new version file has another length than the dropped one, so it cannot take its four values"
        );
        fs::write(&self.kept, &new).expect("the new bytes in the dropped file");
        fs::rename(&self.kept, &self.version).expect("in place");
        fs::OpenOptions::new()
            .write(true)
            .open(&self.version)
            .expect("open")
            .set_modified(self.old.modified)
            .expect("time");
        assert_eq!(four_values(&self.version), self.old);
        assert_eq!(fs::read(&self.version).expect("read"), new);
    }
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
        let base = catalog.load_table(&name("t")).await.expect("load");
        let base_location = base.metadata_location().map(str::to_string);
        let staged = StagedTableTransaction::begin_replace(&base, creation("t"))
            .await
            .expect("stage");
        let staging = match change {
            Change::ReplaceBeside => Some(staged_publish_table(&staged, true).expect("staging")),
            Change::Commit | Change::Replace => None,
        };
        let dropped = Dropped::keep(&bed, "ns/t/metadata/v1.metadata.json");
        drop_and_maybe_create(&bed, Meanwhile::Replaced).await;
        dropped.lend_its_values_to_the_new_file();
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
            panic!("{change:?} landed on another table of the name");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_holds_the_dropped_table_in_its_cache_reads_the_new_one() {
    let bed = Bed::new();
    let opened = bed.catalog().await;
    opened
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    let reader = session(opened);
    let writer = session(bed.catalog().await);
    run(&writer, "CREATE TABLE hc.ns.t (id BIGINT)").await;
    assert_eq!(answer(&reader).await, (vec!["id".to_string()], vec![]));
    let dropped = Dropped::keep(&bed, "ns/t/metadata/v1.metadata.json");
    run(&writer, "DROP TABLE hc.ns.t").await;
    run(&writer, "CREATE TABLE hc.ns.t (nr BIGINT)").await;
    dropped.lend_its_values_to_the_new_file();
    assert_eq!(answer(&reader).await, (vec!["nr".to_string()], vec![]));
}
