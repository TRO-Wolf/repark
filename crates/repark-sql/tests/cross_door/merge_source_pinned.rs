use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result as FusionResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use repark_core::ReparkSession;
use tempfile::TempDir;

use crate::merge_source_once::{
    COW, Door, MOR, Row, Shape, batch_of, create_target, door, rows, run,
};

const NAMES: [&str; 3] = ["id", "k", "s"];
const UPSERT: &str = "WHEN MATCHED THEN UPDATE SET s = u.s \
                      WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, u.s)";

fn tagged(ids: std::ops::RangeInclusive<i32>, tag: &str) -> Vec<Row> {
    ids.map(|id| (id, format!("k{id}"), format!("{tag}{id}")))
        .collect()
}

fn first_source() -> Vec<Row> {
    tagged(5..=14, "a")
}

fn second_source() -> Vec<Row> {
    tagged(105..=114, "b")
}

fn near_file() -> Vec<Row> {
    tagged(1..=10, "t")
}

fn far_file() -> Vec<Row> {
    tagged(101..=110, "t")
}

fn ident(name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new("ns".to_string()), name.to_string())
}

fn catalog(session: &ReparkSession) -> Arc<dyn Catalog> {
    Arc::clone(
        session
            .catalogs_snapshot()
            .get("ice")
            .expect("the ice catalog"),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fire {
    Planned,
    Evaluated,
}

#[derive(Debug)]
struct Nudge {
    signature: Signature,
    catalog: Arc<dyn Catalog>,
    source: TableIdent,
    replacement: RecordBatch,
    calls: Arc<AtomicUsize>,
    fire: Fire,
}

impl PartialEq for Nudge {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.calls, &other.calls)
    }
}

impl Eq for Nudge {}

impl Hash for Nudge {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.calls).hash(state);
    }
}

impl Nudge {
    fn once(&self, fire: Fire) {
        if self.fire == fire && self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.replace_source();
        }
    }

    fn replace_source(&self) {
        let catalog = Arc::clone(&self.catalog);
        let source = self.source.clone();
        let replacement = self.replacement.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("the second task's runtime");
            runtime.block_on(async move {
                let table = catalog.load_table(&source).await.expect("load the source");
                let files = repark_iceberg::write_data_files(&table, vec![replacement])
                    .await
                    .expect("write the second source");
                repark_iceberg::commit_overwrite_replace_all(&catalog, &table, files)
                    .await
                    .expect("commit the second source");
            });
        })
        .join()
        .expect("the second task");
    }
}

impl ScalarUDFImpl for Nudge {
    fn name(&self) -> &'static str {
        "nudge"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arguments: &[DataType]) -> FusionResult<DataType> {
        self.once(Fire::Planned);
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> FusionResult<ColumnarValue> {
        self.once(Fire::Evaluated);
        Ok(args.args.into_iter().next().expect("one argument"))
    }
}

fn register_nudge(session: &ReparkSession, source: &str, fire: Fire) -> Arc<AtomicUsize> {
    let calls = Arc::new(AtomicUsize::new(0));
    let nudge = Nudge {
        signature: Signature::exact(vec![DataType::Int32], Volatility::Immutable),
        catalog: catalog(session),
        source: ident(source),
        replacement: batch_of(NAMES, &second_source()),
        calls: Arc::clone(&calls),
        fire,
    };
    session.context().register_udf(ScalarUDF::from(nudge));
    calls
}

async fn seeded(session: &ReparkSession, name: &str, mode: &str) {
    create_target(session, name, mode, NAMES, &near_file()).await;
    repark_iceberg::append(
        &catalog(session),
        &ident(name),
        vec![batch_of(NAMES, &far_file())],
    )
    .await
    .expect("the second target file");
}

fn target_rows() -> Vec<Row> {
    let mut all = near_file();
    all.extend(far_file());
    all.sort();
    all
}

fn read_on_another_thread(session: &Arc<ReparkSession>, table: String) -> Vec<Row> {
    let session = Arc::clone(session);
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the reader's runtime")
            .block_on(async move { rows(&session, &table, NAMES).await })
    })
    .join()
    .expect("the reader")
}

const SHAPES: [(Fire, &str); 2] = [
    (
        Fire::Evaluated,
        "MERGE INTO ice.ns.{t} t USING ice.ns.{s} u ON t.id = nudge(u.id) {upsert}",
    ),
    (
        Fire::Planned,
        "MERGE INTO ice.ns.{t} t USING (SELECT nudge(id) AS id, k, s FROM ice.ns.{s}) u \
         ON t.id = u.id {upsert}",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_same_session_commit_between_passes_leaves_every_pass_on_the_first_snapshot() {
    let mut failures = Vec::new();
    let mut cells = 0;
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = Arc::new(door(door_kind, &warehouse).await);
        for (mode, (fire, text)) in [COW, MOR]
            .into_iter()
            .flat_map(|mode| SHAPES.into_iter().map(move |shape| (mode, shape)))
        {
            let suffix = format!("{}_{fire:?}", mode.replace('-', "_")).to_lowercase();
            let (target, source) = (format!("t_{suffix}"), format!("src_{suffix}"));
            seeded(&session, &target, mode).await;
            create_target(&session, &source, mode, NAMES, &first_source()).await;
            let fired = register_nudge(&session, &source, fire);
            let statement = text
                .replace("{t}", &target)
                .replace("{s}", &source)
                .replace("{upsert}", UPSERT);
            let cell = format!("{door_kind:?} {mode} {fire:?}");
            cells += 1;
            if let Err(error) = run(&session, &statement).await {
                failures.push(format!("{cell}: the MERGE failed: {error}"));
                continue;
            }
            if fired.load(Ordering::SeqCst) == 0 {
                failures.push(format!("{cell}: the second task never committed"));
            }
            let stored = rows(&session, &format!("ice.ns.{target}"), NAMES).await;
            let first = Shape::Upsert.expected(&target_rows(), &first_source());
            if stored != first {
                let second = Shape::Upsert.expected(&target_rows(), &second_source());
                let verdict = if stored == second {
                    "the second snapshot"
                } else {
                    "two snapshots"
                };
                failures.push(format!(
                    "{cell}: the passes read {verdict}: stored {stored:?}"
                ));
            }
            let mut newest = second_source();
            newest.sort();
            let here = rows(&session, &format!("ice.ns.{source}"), NAMES).await;
            if here != newest {
                failures.push(format!("{cell}: the next statement read {here:?}"));
            }
            let there = read_on_another_thread(&session, format!("ice.ns.{source}"));
            if there != newest {
                failures.push(format!(
                    "{cell}: a statement on another thread read {there:?}"
                ));
            }
            let again = format!("again_{suffix}");
            seeded(&session, &again, mode).await;
            let plain = format!(
                "MERGE INTO ice.ns.{again} t USING ice.ns.{source} u ON t.id = u.id {UPSERT}"
            );
            match run(&session, &plain).await {
                Ok(_) => {
                    let stored = rows(&session, &format!("ice.ns.{again}"), NAMES).await;
                    let wanted = Shape::Upsert.expected(&target_rows(), &second_source());
                    if stored != wanted {
                        failures.push(format!(
                            "{cell}: the next MERGE read an older source: {stored:?}"
                        ));
                    }
                }
                Err(error) => failures.push(format!("{cell}: the next MERGE failed: {error}")),
            }
        }
    }
    assert_eq!(cells, 8);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

const CHANGES: [(&str, Fire, &str); 4] = [
    ("delete", Fire::Planned, DELETE_IN),
    ("delete", Fire::Evaluated, DELETE_IN),
    ("update", Fire::Planned, UPDATE_IN),
    ("update", Fire::Evaluated, UPDATE_IN),
];

const DELETE_IN: &str =
    "DELETE FROM ice.ns.{t} WHERE id IN (SELECT id FROM ice.ns.{s} WHERE nudge(id) = id)";
const UPDATE_IN: &str =
    "UPDATE ice.ns.{t} SET s = 'u' WHERE id IN (SELECT id FROM ice.ns.{s} WHERE nudge(id) = id)";

fn changed(verb: &str, source: &[Row]) -> Vec<Row> {
    let named: Vec<i32> = source.iter().map(|row| row.0).collect();
    let mut kept: Vec<Row> = target_rows()
        .into_iter()
        .filter_map(|row| match (named.contains(&row.0), verb) {
            (true, "delete") => None,
            (true, _) => Some((row.0, row.1, "u".to_string())),
            (false, _) => Some(row),
        })
        .collect();
    kept.sort();
    kept
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_or_delete_with_a_subquery_reads_its_first_snapshot_in_every_pass() {
    let mut failures = Vec::new();
    let mut cells = 0;
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        for (mode, (verb, fire, text)) in [COW, MOR]
            .into_iter()
            .flat_map(|mode| CHANGES.into_iter().map(move |change| (mode, change)))
        {
            let suffix = format!("{}_{verb}_{fire:?}", mode.replace('-', "_")).to_lowercase();
            let (target, source) = (format!("d_{suffix}"), format!("ds_{suffix}"));
            seeded(&session, &target, mode).await;
            create_target(&session, &source, mode, NAMES, &first_source()).await;
            let fired = register_nudge(&session, &source, fire);
            let statement = text.replace("{t}", &target).replace("{s}", &source);
            let cell = format!("{door_kind:?} {mode} {verb} {fire:?}");
            cells += 1;
            if let Err(error) = run(&session, &statement).await {
                failures.push(format!("{cell}: the statement failed: {error}"));
                continue;
            }
            if fired.load(Ordering::SeqCst) == 0 {
                failures.push(format!("{cell}: the second task never committed"));
            }
            let stored = rows(&session, &format!("ice.ns.{target}"), NAMES).await;
            if stored != changed(verb, &first_source()) {
                let verdict = if stored == changed(verb, &second_source()) {
                    "the second snapshot"
                } else {
                    "two snapshots"
                };
                failures.push(format!(
                    "{cell}: the passes read {verdict}: stored {stored:?}"
                ));
            }
        }
    }
    assert_eq!(cells, 16);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

const LISTS: [(&str, &str, &str); 8] = [
    (
        "a source table",
        "MERGE",
        "MERGE INTO ice.ns.{t} t USING ice.ns.{s} AS u(id, k, s) ON t.id = u.id {upsert}",
    ),
    (
        "a source table without AS",
        "MERGE",
        "MERGE INTO ice.ns.{t} t USING ice.ns.{s} u(id, k, s) ON t.id = u.id {upsert}",
    ),
    (
        "a source subquery",
        "MERGE",
        "MERGE INTO ice.ns.{t} t USING (SELECT k, id, s FROM ice.ns.{s}) AS u(id, k, s) \
         ON t.id = u.id {upsert}",
    ),
    (
        "too few names",
        "MERGE",
        "MERGE INTO ice.ns.{t} t USING ice.ns.{s} AS u(id, k) ON t.id = u.id {upsert}",
    ),
    (
        "too many names",
        "MERGE",
        "MERGE INTO ice.ns.{t} t USING ice.ns.{s} AS u(id, k, s, extra) ON t.id = u.id {upsert}",
    ),
    (
        "the target",
        "MERGE",
        "MERGE INTO ice.ns.{t} AS x(id, k, s) USING ice.ns.{s} u ON x.id = u.id \
         WHEN MATCHED THEN UPDATE SET s = u.s \
         WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, u.s)",
    ),
    (
        "an UPDATE target",
        "UPDATE",
        "UPDATE ice.ns.{t} AS x(id, k, s) SET s = 'z' WHERE x.id < 5",
    ),
    (
        "a DELETE target",
        "DELETE",
        "DELETE FROM ice.ns.{t} AS x(id, k, s) WHERE x.id < 5",
    ),
];

fn refusal(operation: &str) -> String {
    format!(
        "[COLUMN_ALIASES_NOT_ALLOWED] Column aliases are not allowed in {operation}. SQLSTATE: 42601"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_list_on_a_merge_source_or_a_write_target_is_refused_by_name_on_both_doors() {
    let mut failures = Vec::new();
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        create_target(&session, "listed", COW, NAMES, &first_source()).await;
        for (index, (form, operation, text)) in LISTS.iter().enumerate() {
            for mode in [COW, MOR] {
                let target = format!("l{index}_{}", mode.replace('-', "_"));
                seeded(&session, &target, mode).await;
                let statement = text
                    .replace("{t}", &target)
                    .replace("{s}", "listed")
                    .replace("{upsert}", UPSERT);
                match run(&session, &statement).await {
                    Ok(_) => failures.push(format!(
                        "{door_kind:?} {mode} {form}: accepted, stored {:?}",
                        rows(&session, &format!("ice.ns.{target}"), NAMES).await
                    )),
                    Err(error) if !error.contains(&refusal(operation)) => failures.push(format!(
                        "{door_kind:?} {mode} {form}: refused with another text: {error}"
                    )),
                    Err(_) => {}
                }
                let stored = rows(&session, &format!("ice.ns.{target}"), NAMES).await;
                if stored != target_rows() {
                    failures.push(format!(
                        "{door_kind:?} {mode} {form}: the target changed: {stored:?}"
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
