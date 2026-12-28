use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result as FusionResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use repark_core::ReparkSession;
use tempfile::TempDir;

use crate::merge_source_once::{COW, Door, MOR, Row, Shape, batch_of, door, rows, run};

const NAMES: [&str; 3] = ["id", "k", "s"];
const UPSERT: &str = "WHEN MATCHED THEN UPDATE SET s = u.s \
                      WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, u.s)";
const SNAPSHOT_ISOLATION: [(&str, &str); 3] = [
    ("write.merge.isolation-level", "snapshot"),
    ("write.update.isolation-level", "snapshot"),
    ("write.delete.isolation-level", "snapshot"),
];

type Action = Arc<dyn Fn() + Send + Sync>;

fn tagged(ids: RangeInclusive<i32>, tag: &str) -> Vec<Row> {
    ids.map(|id| (id, format!("k{id}"), format!("{tag}{id}")))
        .collect()
}

fn first_source() -> Vec<Row> {
    tagged(5..=14, "a")
}

fn second_source() -> Vec<Row> {
    tagged(105..=114, "b")
}

fn target_rows() -> Vec<Row> {
    let mut all = tagged(1..=10, "t");
    all.extend(tagged(101..=110, "t"));
    all.sort();
    all
}

fn sorted(mut found: Vec<Row>) -> Vec<Row> {
    found.sort();
    found
}

fn ident(name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new("ns".to_string()), name.to_string())
}

fn handle(session: &ReparkSession, catalog: &str) -> Arc<dyn Catalog> {
    Arc::clone(
        session
            .catalogs_snapshot()
            .get(catalog)
            .expect("a registered catalog"),
    )
}

fn blocking<F: Future>(work: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime of its own")
        .block_on(work)
}

fn on_another_thread<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::spawn(work).join().expect("another thread")
}

async fn create_in(
    session: &ReparkSession,
    catalog: &str,
    name: &str,
    mode: &str,
    found: &[Row],
    extra: &[(&str, &str)],
) {
    let catalog = handle(session, catalog);
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, NAMES[0], Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, NAMES[1], Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, NAMES[2], Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    let mut properties: HashMap<String, String> =
        ["write.merge.mode", "write.update.mode", "write.delete.mode"]
            .into_iter()
            .map(|key| (key.to_string(), mode.to_string()))
            .collect();
    properties.extend(
        extra
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
    );
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .format_version(FormatVersion::V2)
        .properties(properties)
        .build();
    catalog
        .create_table(&NamespaceIdent::new("ns".to_string()), creation)
        .await
        .expect("create a table");
    repark_iceberg::append(&catalog, &ident(name), vec![batch_of(NAMES, found)])
        .await
        .expect("seed a table");
}

async fn seeded_in(
    session: &ReparkSession,
    catalog: &str,
    name: &str,
    mode: &str,
    extra: &[(&str, &str)],
) {
    create_in(session, catalog, name, mode, &tagged(1..=10, "t"), extra).await;
    repark_iceberg::append(
        &handle(session, catalog),
        &ident(name),
        vec![batch_of(NAMES, &tagged(101..=110, "t"))],
    )
    .await
    .expect("the second target file");
}

fn replace_with(catalog: Arc<dyn Catalog>, table: TableIdent, found: Vec<Row>) -> Action {
    Arc::new(move || {
        let (catalog, table, found) = (Arc::clone(&catalog), table.clone(), found.clone());
        blocking(async move {
            let loaded = catalog.load_table(&table).await.expect("load");
            let files = repark_iceberg::write_data_files(&loaded, vec![batch_of(NAMES, &found)])
                .await
                .expect("write the replacement");
            repark_iceberg::commit_overwrite_replace_all(&catalog, &loaded, files)
                .await
                .expect("commit the replacement");
        });
    })
}

fn append_to(catalog: Arc<dyn Catalog>, table: TableIdent, found: Vec<Row>) -> Action {
    Arc::new(move || {
        let (catalog, table, found) = (Arc::clone(&catalog), table.clone(), found.clone());
        blocking(async move {
            repark_iceberg::append(&catalog, &table, vec![batch_of(NAMES, &found)])
                .await
                .expect("append beside the statement");
        });
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fire {
    Planned,
    Evaluated,
}

struct Nudge {
    signature: Signature,
    action: Action,
    calls: Arc<AtomicUsize>,
    fire: Fire,
}

impl fmt::Debug for Nudge {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Nudge")
            .field("fire", &self.fire)
            .finish_non_exhaustive()
    }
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
            let action = Arc::clone(&self.action);
            on_another_thread(move || action());
        }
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

fn nudged(session: &ReparkSession, fire: Fire, action: Action) -> Arc<AtomicUsize> {
    let calls = Arc::new(AtomicUsize::new(0));
    let nudge = Nudge {
        signature: Signature::exact(vec![DataType::Int32], Volatility::Immutable),
        action,
        calls: Arc::clone(&calls),
        fire,
    };
    session.context().register_udf(ScalarUDF::from(nudge));
    calls
}

fn unnudged(session: &ReparkSession) {
    session.context().deregister_udf("nudge");
}

fn suffix(parts: &[&str]) -> String {
    parts.join("_").replace('-', "_").to_lowercase()
}

async fn with_second_catalog(door_kind: Door, session: &ReparkSession, warehouse: &TempDir) {
    session
        .register_memory_catalog("ice2", warehouse.path().to_str().expect("path"))
        .await
        .expect("the second catalog");
    let namespace = match door_kind {
        Door::Spark => "CREATE NAMESPACE IF NOT EXISTS ice2.ns",
        Door::Native => "CREATE SCHEMA IF NOT EXISTS ice2.ns",
    };
    run(session, namespace).await.expect("the second namespace");
}

fn changed(verb: &str, source: &[Row]) -> Vec<Row> {
    let named: Vec<i32> = source.iter().map(|row| row.0).collect();
    sorted(
        target_rows()
            .into_iter()
            .filter_map(|row| match (named.contains(&row.0), verb) {
                (true, "delete") => None,
                (true, _) => Some((row.0, row.1, "u".to_string())),
                (false, _) => Some(row),
            })
            .collect(),
    )
}

const MERGE_SHAPES: [(Fire, &str); 2] = [
    (
        Fire::Evaluated,
        "MERGE INTO ice.ns.{t} t USING {s} u ON t.id = nudge(u.id) {upsert}",
    ),
    (
        Fire::Planned,
        "MERGE INTO ice.ns.{t} t USING (SELECT nudge(id) AS id, k, s FROM {s}) u \
         ON t.id = u.id {upsert}",
    ),
];

const CHANGES: [(&str, Fire, &str); 4] = [
    ("delete", Fire::Planned, DELETE_IN),
    ("delete", Fire::Evaluated, DELETE_IN),
    ("update", Fire::Planned, UPDATE_IN),
    ("update", Fire::Evaluated, UPDATE_IN),
];

const DELETE_IN: &str =
    "DELETE FROM ice.ns.{t} WHERE id IN (SELECT id FROM {s} WHERE nudge(id) = id)";
const UPDATE_IN: &str =
    "UPDATE ice.ns.{t} SET s = 'u' WHERE id IN (SELECT id FROM {s} WHERE nudge(id) = id)";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_in_another_catalog_with_the_targets_name_is_pinned_like_any_source() {
    let mut failures = Vec::new();
    let mut cells = 0;
    for door_kind in [Door::Spark, Door::Native] {
        let (warehouse, other) = (TempDir::new().expect("w"), TempDir::new().expect("w2"));
        let session = door(door_kind, &warehouse).await;
        with_second_catalog(door_kind, &session, &other).await;
        for mode in [COW, MOR] {
            let merges = MERGE_SHAPES
                .iter()
                .map(|(fire, text)| ("merge", *fire, *text));
            for (verb, fire, text) in merges.chain(CHANGES) {
                let name = format!("t_{}", suffix(&[mode, verb, &format!("{fire:?}")]));
                seeded_in(&session, "ice", &name, mode, &[]).await;
                create_in(&session, "ice2", &name, mode, &first_source(), &[]).await;
                let replace = replace_with(handle(&session, "ice2"), ident(&name), second_source());
                let fired = nudged(&session, fire, replace);
                let statement = text
                    .replace("{t}", &name)
                    .replace("{s}", &format!("ice2.ns.{name}"))
                    .replace("{upsert}", UPSERT);
                let cell = format!("{door_kind:?} {mode} {verb} {fire:?}");
                cells += 1;
                if let Err(error) = run(&session, &statement).await {
                    failures.push(format!("{cell}: the statement failed: {error}"));
                    continue;
                }
                if fired.load(Ordering::SeqCst) == 0 {
                    failures.push(format!("{cell}: the other catalog was never committed"));
                }
                let stored = rows(&session, &format!("ice.ns.{name}"), NAMES).await;
                let wanted = match verb {
                    "merge" => Shape::Upsert.expected(&target_rows(), &first_source()),
                    _ => changed(verb, &first_source()),
                };
                if stored != wanted {
                    failures.push(format!("{cell}: the passes read two states: {stored:?}"));
                }
            }
        }
        unnudged(&session);
    }
    assert_eq!(cells, 24);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ViewKind {
    Frame,
    Sql,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ViewChange {
    Replaced,
    Dropped,
}

async fn make_view(
    session: &ReparkSession,
    door_kind: Door,
    kind: ViewKind,
    view: &str,
    from: &str,
) {
    let select = format!("SELECT id, k, s FROM ice.ns.{from}");
    match (kind, door_kind) {
        (ViewKind::Frame, _) => {
            let frame = session.sql(&select).await.expect("the view's frame");
            session
                .create_or_replace_temp_view_from(view, &frame)
                .expect("the frame view");
        }
        (ViewKind::Sql, Door::Spark) => {
            run(
                session,
                &format!("CREATE OR REPLACE TEMP VIEW {view} AS {select}"),
            )
            .await
            .expect("the SQL temp view");
        }
        (ViewKind::Sql, Door::Native) => {
            run(
                session,
                &format!("CREATE OR REPLACE VIEW {view} AS {select}"),
            )
            .await
            .expect("the SQL view");
        }
    }
}

fn change_view(
    session: &ReparkSession,
    door_kind: Door,
    kind: ViewKind,
    change: ViewChange,
    view: &str,
    to: &str,
) -> Action {
    let (session, view, to) = (session.clone(), view.to_string(), to.to_string());
    Arc::new(move || {
        let (session, view, to) = (session.clone(), view.clone(), to.clone());
        blocking(async move {
            match change {
                ViewChange::Replaced => make_view(&session, door_kind, kind, &view, &to).await,
                ViewChange::Dropped => {
                    session.drop_temp_view(&view).expect("drop the view");
                }
            }
        });
    })
}

async fn read_view(session: &ReparkSession, view: &str) -> Result<Vec<Row>, String> {
    let batches = run(session, &format!("SELECT id, k, s FROM {view}")).await?;
    let count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    if count == 0 {
        return Ok(Vec::new());
    }
    Ok(rows(session, view, NAMES).await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temp_view_replaced_or_dropped_between_passes_leaves_every_pass_on_the_first_view() {
    let mut failures = Vec::new();
    let mut cells = 0;
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        for kind in [ViewKind::Frame, ViewKind::Sql] {
            for change in [ViewChange::Replaced, ViewChange::Dropped] {
                for mode in [COW, MOR] {
                    for (fire, text) in MERGE_SHAPES {
                        let tag = suffix(&[
                            &format!("{kind:?}"),
                            &format!("{change:?}"),
                            mode,
                            &format!("{fire:?}"),
                        ]);
                        let (target, view) = (format!("t_{tag}"), format!("v_{tag}"));
                        let (first, second) = (format!("a_{tag}"), format!("b_{tag}"));
                        seeded_in(&session, "ice", &target, mode, &[]).await;
                        create_in(&session, "ice", &first, mode, &first_source(), &[]).await;
                        create_in(&session, "ice", &second, mode, &second_source(), &[]).await;
                        make_view(&session, door_kind, kind, &view, &first).await;
                        let act = change_view(&session, door_kind, kind, change, &view, &second);
                        let fired = nudged(&session, fire, act);
                        let statement = text
                            .replace("{t}", &target)
                            .replace("{s}", &view)
                            .replace("{upsert}", UPSERT);
                        let cell = format!("{door_kind:?} {kind:?} {change:?} {mode} {fire:?}");
                        cells += 1;
                        if let Err(error) = run(&session, &statement).await {
                            failures.push(format!("{cell}: the MERGE failed: {error}"));
                            continue;
                        }
                        if fired.load(Ordering::SeqCst) == 0 {
                            failures.push(format!("{cell}: the view was never changed"));
                        }
                        let stored = rows(&session, &format!("ice.ns.{target}"), NAMES).await;
                        if stored != Shape::Upsert.expected(&target_rows(), &first_source()) {
                            failures.push(format!("{cell}: the passes read two views: {stored:?}"));
                        }
                        let newest = match change {
                            ViewChange::Replaced => Ok(sorted(second_source())),
                            ViewChange::Dropped => Err(()),
                        };
                        let here = read_view(&session, &view).await.map_err(|_| ());
                        if here != newest {
                            failures.push(format!("{cell}: the next read here saw {here:?}"));
                        }
                        let (other, name) = (session.clone(), view.clone());
                        let there = on_another_thread(move || {
                            blocking(async move { read_view(&other, &name).await.map_err(|_| ()) })
                        });
                        if there != newest {
                            failures.push(format!("{cell}: the next read elsewhere saw {there:?}"));
                        }
                    }
                }
            }
        }
        unnudged(&session);
    }
    assert_eq!(cells, 32);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_that_replaces_a_view_from_itself_keeps_its_meaning() {
    let mut found = Vec::new();
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        create_in(&session, "ice", "base", COW, &first_source(), &[]).await;
        make_view(&session, door_kind, ViewKind::Sql, "selfv", "base").await;
        let text = match door_kind {
            Door::Spark => {
                "CREATE OR REPLACE TEMP VIEW selfv AS SELECT id, k, concat('x', s) AS s FROM selfv"
            }
            Door::Native => {
                "CREATE OR REPLACE VIEW selfv AS SELECT id, k, concat('x', s) AS s FROM selfv"
            }
        };
        let answer = match run(&session, text).await {
            Ok(_) => format!("{:?}", read_view(&session, "selfv").await),
            Err(error) => format!("refused: {error}"),
        };
        found.push(format!("{door_kind:?}: {answer}"));
    }
    let wanted: Vec<Row> = first_source()
        .into_iter()
        .map(|row| (row.0, row.1, format!("x{}", row.2)))
        .collect();
    assert!(
        found[0].contains("RECURSIVE_VIEW") || found[0].contains("ecursive"),
        "{found:?}"
    );
    assert_eq!(
        found[1],
        format!("Native: {:?}", Ok::<_, String>(sorted(wanted)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_temp_view_is_found_old_or_new_and_never_missing() {
    let warehouse = TempDir::new().expect("warehouse");
    let session = door(Door::Spark, &warehouse).await;
    create_in(&session, "ice", "fa", COW, &first_source(), &[]).await;
    create_in(&session, "ice", "fb", COW, &second_source(), &[]).await;
    make_view(&session, Door::Spark, ViewKind::Frame, "fv", "fa").await;
    make_view(&session, Door::Spark, ViewKind::Sql, "sv", "fa").await;
    let frames = [
        session
            .sql("SELECT id, k, s FROM ice.ns.fa")
            .await
            .expect("a"),
        session
            .sql("SELECT id, k, s FROM ice.ns.fb")
            .await
            .expect("b"),
    ];
    let done = Arc::new(AtomicBool::new(false));
    let framer = {
        let (session, done) = (session.clone(), Arc::clone(&done));
        std::thread::spawn(move || {
            for turn in 0..4_000 {
                session
                    .create_or_replace_temp_view_from("fv", &frames[turn % 2])
                    .expect("replace the frame view");
            }
            done.store(true, Ordering::SeqCst);
        })
    };
    let sql = {
        let (session, done) = (session.clone(), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut turn = 0;
            while !done.load(Ordering::SeqCst) {
                let from = if turn % 2 == 0 { "fb" } else { "fa" };
                blocking(run(
                    &session,
                    &format!(
                        "CREATE OR REPLACE TEMP VIEW sv AS SELECT id, k, s FROM ice.ns.{from}"
                    ),
                ))
                .expect("replace the SQL view");
                turn += 1;
            }
            turn
        })
    };
    let (mut looked, mut missing) = (0_usize, Vec::new());
    while !done.load(Ordering::SeqCst) {
        for view in ["fv", "sv"] {
            looked += 1;
            if !session
                .context()
                .table_exist(view)
                .expect("a home reference")
            {
                missing.push(view);
            }
        }
    }
    framer.join().expect("the frame replacer");
    let replaced = sql.join().expect("the SQL replacer");
    assert!(
        looked > 1_000 && replaced > 10,
        "{looked} lookups, {replaced} SQL replacements"
    );
    assert!(
        missing.is_empty(),
        "{} of {looked} lookups missed: {missing:?}",
        missing.len()
    );
}

fn self_source(name: &str) -> String {
    format!("(SELECT id, k, concat('m', s) AS s FROM ice.ns.{name} WHERE id < 50)")
}

fn merged_over(target: &[Row]) -> Vec<Row> {
    sorted(
        target
            .iter()
            .map(|row| match row.0 < 50 {
                true => (row.0, row.1.clone(), format!("m{}", row.2)),
                false => row.clone(),
            })
            .collect(),
    )
}

async fn parent_operation(session: &ReparkSession, name: &str) -> Option<String> {
    let table = handle(session, "ice").load_table(&ident(name)).await.ok()?;
    let metadata = table.metadata();
    let parent = metadata.current_snapshot()?.parent_snapshot_id()?;
    let operation = &metadata.snapshot_by_id(parent)?.summary().operation;
    Some(format!("{operation:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_reads_its_target_reads_the_snapshot_of_the_target_scan() {
    let mut failures = Vec::new();
    let mut cells = 0;
    let appended = tagged(20..=20, "t");
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        for mode in [COW, MOR] {
            for snapshot in [true, false] {
                let name = format!("t_{}_{snapshot}", suffix(&[mode]));
                let extra: &[(&str, &str)] = if snapshot { &SNAPSHOT_ISOLATION } else { &[] };
                seeded_in(&session, "ice", &name, mode, extra).await;
                let add = append_to(handle(&session, "ice"), ident(&name), appended.clone());
                let fired = nudged(&session, Fire::Evaluated, add);
                let statement = format!(
                    "MERGE INTO ice.ns.{name} t USING {} u ON t.id = nudge(u.id) {UPSERT}",
                    self_source(&name)
                );
                let cell = format!("{door_kind:?} {mode} snapshot={snapshot}");
                cells += 1;
                let answer = run(&session, &statement).await;
                if fired.load(Ordering::SeqCst) == 0 {
                    failures.push(format!("{cell}: the thread never appended"));
                }
                let stored = rows(&session, &format!("ice.ns.{name}"), NAMES).await;
                let mut with_append = target_rows();
                with_append.extend(appended.clone());
                let over_scan = {
                    let mut merged = merged_over(&target_rows());
                    merged.extend(appended.clone());
                    sorted(merged)
                };
                match (snapshot, answer) {
                    (true, Ok(_)) => {
                        if stored != over_scan && stored != merged_over(&with_append) {
                            failures.push(format!("{cell}: two states of the target: {stored:?}"));
                        }
                        if stored == over_scan
                            && parent_operation(&session, &name).await.as_deref() != Some("Append")
                        {
                            failures.push(format!("{cell}: the commit was not re-based"));
                        }
                    }
                    (true, Err(error)) => failures.push(format!("{cell}: refused: {error}")),
                    (false, Ok(_)) => failures.push(format!("{cell}: committed: {stored:?}")),
                    (false, Err(error)) => {
                        if !error.contains("Found conflicting files") {
                            failures.push(format!("{cell}: refused with another text: {error}"));
                        }
                        if stored != sorted(with_append) {
                            failures.push(format!("{cell}: the refusal changed rows: {stored:?}"));
                        }
                    }
                }
            }
            for verb in ["update", "delete"] {
                let name = format!("d_{}", suffix(&[mode, verb]));
                seeded_in(&session, "ice", &name, mode, &SNAPSHOT_ISOLATION).await;
                let replacement = tagged(201..=210, "n");
                let swap = replace_with(handle(&session, "ice"), ident(&name), replacement.clone());
                let fired = nudged(&session, Fire::Evaluated, swap);
                let text = if verb == "update" {
                    UPDATE_IN
                } else {
                    DELETE_IN
                };
                let statement = text
                    .replace("{t}", &name)
                    .replace("{s}", &format!("ice.ns.{name}"));
                let cell = format!("{door_kind:?} {mode} {verb}");
                cells += 1;
                let answer = run(&session, &statement).await;
                if fired.load(Ordering::SeqCst) == 0 {
                    failures.push(format!("{cell}: the thread never replaced the target"));
                }
                let stored = rows(&session, &format!("ice.ns.{name}"), NAMES).await;
                if answer.is_ok() {
                    failures.push(format!("{cell}: committed over two states: {stored:?}"));
                }
                if stored != sorted(replacement) {
                    failures.push(format!("{cell}: the thread's rows changed: {stored:?}"));
                }
            }
        }
        unnudged(&session);
    }
    assert_eq!(cells, 16);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_native_doors_update_and_delete_read_one_source_state_while_a_thread_flips_it() {
    let warehouse = TempDir::new().expect("warehouse");
    let session = door(Door::Native, &warehouse).await;
    create_in(&session, "ice", "flip", COW, &first_source(), &[]).await;
    let stop = Arc::new(AtomicBool::new(false));
    let flipper = {
        let (catalog, stop) = (handle(&session, "ice"), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut flips = 0_usize;
            while !stop.load(Ordering::SeqCst) {
                let side = if flips % 2 == 0 {
                    second_source()
                } else {
                    first_source()
                };
                replace_with(Arc::clone(&catalog), ident("flip"), side)();
                flips += 1;
            }
            flips
        })
    };
    let mut failures = Vec::new();
    let mut runs = 0;
    for mode in [COW, MOR] {
        for verb in ["update", "delete"] {
            for round in 0..20 {
                let name = format!("f_{}_{round}", suffix(&[mode, verb]));
                seeded_in(&session, "ice", &name, mode, &[]).await;
                let statement = match verb {
                    "update" => format!(
                        "UPDATE ice.ns.{name} SET s = 'u' WHERE id IN (SELECT id FROM ice.ns.flip)"
                    ),
                    _ => format!(
                        "DELETE FROM ice.ns.{name} WHERE id IN (SELECT id FROM ice.ns.flip)"
                    ),
                };
                runs += 1;
                if let Err(error) = run(&session, &statement).await {
                    failures.push(format!("{mode} {verb} {round}: failed: {error}"));
                    continue;
                }
                let stored = rows(&session, &format!("ice.ns.{name}"), NAMES).await;
                if stored != changed(verb, &first_source())
                    && stored != changed(verb, &second_source())
                {
                    failures.push(format!(
                        "{mode} {verb} {round}: two source states: {stored:?}"
                    ));
                }
            }
        }
    }
    stop.store(true, Ordering::SeqCst);
    let flips = flipper.join().expect("the flipper");
    assert!(flips > 10, "the source flipped {flips} times");
    assert_eq!(runs, 80);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Ends,
    Fails,
    Dropped,
}

const DOUBLED: &str = "(SELECT v.id, v.k, v.s FROM {v} v JOIN ice.ns.{t} w ON w.id = nudge(v.id) \
                       UNION ALL SELECT v.id, v.k, v.s FROM {v} v)";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_pinned_statement_ends_fails_or_is_dropped_the_next_read_sees_the_newest_state() {
    let mut failures = Vec::new();
    let mut cells = 0;
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        create_in(&session, "ice", "na", COW, &first_source(), &[]).await;
        create_in(&session, "ice", "nb", COW, &second_source(), &[]).await;
        for round in 0..20 {
            for ending in [Ending::Ends, Ending::Fails, Ending::Dropped] {
                let tag = suffix(&[&format!("{ending:?}"), &round.to_string()]);
                let (target, view) = (format!("e_{tag}"), format!("ev_{tag}"));
                seeded_in(&session, "ice", &target, MOR, &SNAPSHOT_ISOLATION).await;
                make_view(&session, door_kind, ViewKind::Frame, &view, "na").await;
                let gate = Arc::new(AtomicBool::new(false));
                let held = Arc::clone(&gate);
                let fired = nudged(
                    &session,
                    Fire::Evaluated,
                    Arc::new(move || {
                        let until = Instant::now() + Duration::from_millis(200);
                        while matches!(ending, Ending::Dropped)
                            && !held.load(Ordering::SeqCst)
                            && Instant::now() < until
                        {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                    }),
                );
                let source = match ending {
                    Ending::Fails => DOUBLED.replace("{v}", &view).replace("{t}", &target),
                    _ => format!(
                        "(SELECT v.id, v.k, v.s FROM {view} v JOIN ice.ns.{target} w \
                         ON w.id = nudge(v.id))"
                    ),
                };
                let statement = format!(
                    "MERGE INTO ice.ns.{target} t USING {source} u ON t.id = u.id {UPSERT}"
                );
                let cell = format!("{door_kind:?} {ending:?} {round}");
                cells += 1;
                let outcome = match ending {
                    Ending::Dropped => {
                        let statement_run = run(&session, &statement);
                        tokio::pin!(statement_run);
                        let seen = loop {
                            tokio::select! {
                                biased;
                                answer = &mut statement_run => {
                                    break format!("finished first: {}", answer.is_ok());
                                }
                                () = tokio::time::sleep(Duration::from_millis(2)) => {
                                    if fired.load(Ordering::SeqCst) > 0 {
                                        break "dropped".to_string();
                                    }
                                }
                            }
                        };
                        gate.store(true, Ordering::SeqCst);
                        seen
                    }
                    _ => match run(&session, &statement).await {
                        Ok(_) => "ended".to_string(),
                        Err(_) => "failed".to_string(),
                    },
                };
                let wanted = match ending {
                    Ending::Ends => "ended",
                    Ending::Fails => "failed",
                    Ending::Dropped => "dropped",
                };
                if outcome != wanted {
                    failures.push(format!("{cell}: {outcome}"));
                }
                make_view(&session, door_kind, ViewKind::Frame, &view, "nb").await;
                repark_iceberg::append(
                    &handle(&session, "ice"),
                    &ident(&target),
                    vec![batch_of(NAMES, &tagged(30..=30, "t"))],
                )
                .await
                .expect("a commit after the statement");
                let mut newest_target = target_rows();
                if outcome == "ended" {
                    newest_target = Shape::Upsert
                        .expected(&target_rows(), &first_source())
                        .into_iter()
                        .filter(|row| row.0 <= 10 || row.0 > 100)
                        .collect();
                }
                newest_target.extend(tagged(30..=30, "t"));
                let newest_target = sorted(newest_target);
                let here_view = read_view(&session, &view).await;
                let here_target = rows(&session, &format!("ice.ns.{target}"), NAMES).await;
                let (other, name, table) = (session.clone(), view.clone(), target.clone());
                let (there_view, there_target) = on_another_thread(move || {
                    blocking(async move {
                        (
                            read_view(&other, &name).await,
                            rows(&other, &format!("ice.ns.{table}"), NAMES).await,
                        )
                    })
                });
                for (place, seen_view, seen_target) in [
                    ("here", here_view, here_target),
                    ("elsewhere", there_view, there_target),
                ] {
                    if seen_view != Ok(sorted(second_source())) {
                        failures.push(format!("{cell}: the view {place}: {seen_view:?}"));
                    }
                    if seen_target != newest_target {
                        failures.push(format!("{cell}: the target {place}: {seen_target:?}"));
                    }
                }
            }
        }
        unnudged(&session);
    }
    assert_eq!(cells, 120);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
