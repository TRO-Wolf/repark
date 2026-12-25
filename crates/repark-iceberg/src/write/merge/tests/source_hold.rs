use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use tempfile::TempDir;

use super::super::source_hold::{HOLD_PROBE, HoldProbe, VIEW_DEPTH, source_plan, unchanging};
use super::super::{MERGE_TEST_INSTRUMENTS, MergeTestInstruments, execute_merge};
use crate::write::concurrency::{WriteConcurrency, with_write_concurrency};
use crate::write::row_level_tests::{
    PLAIN, Row, Shape, arrow_schema, batch, fixture, merge, merged,
};

const POOL: usize = 256 * 1024 * 1024;
const CHUNKS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Done,
    Fails,
    Waits,
}

#[derive(Debug)]
struct ScriptedSource {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    ending: Ending,
    executions: Arc<AtomicUsize>,
}

impl PartitionStream for ScriptedSource {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let rows = futures::stream::iter(self.batches.clone().into_iter().map(Ok));
        let stream = match self.ending {
            Ending::Done => rows.boxed(),
            Ending::Fails => rows
                .chain(futures::stream::once(async {
                    Err(DataFusionError::Execution(
                        "the planted source failure".to_string(),
                    ))
                }))
                .boxed(),
            Ending::Waits => rows.chain(futures::stream::pending()).boxed(),
        };
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ))
    }
}

fn change_ids() -> Vec<i32> {
    (0..650).filter(|id| id % 10 == 3 || *id >= 600).collect()
}

fn chunks(ids: &[i32]) -> Vec<RecordBatch> {
    ids.chunks(ids.len().div_ceil(CHUNKS))
        .map(|chunk| batch(chunk, "m", |id| (id / 100) % 3))
        .collect()
}

fn register_scripted(ctx: &SessionContext, ids: &[i32], ending: Ending) -> Arc<AtomicUsize> {
    let executions = Arc::new(AtomicUsize::new(0));
    let source = ScriptedSource {
        schema: arrow_schema(),
        batches: chunks(ids),
        ending,
        executions: Arc::clone(&executions),
    };
    let table = StreamingTable::try_new(arrow_schema(), vec![Arc::new(source)]).expect("source");
    ctx.register_table("changes", Arc::new(table))
        .expect("register");
    executions
}

fn bounded_session(spill: &Path, fraction_ppm: u64) -> SessionContext {
    let mut concurrency = WriteConcurrency::new(4).expect("writers");
    concurrency.resource_bounds.merge_source_ppm = fraction_ppm;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(POOL)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Directories(vec![spill.to_path_buf()])),
        )
        .build_arc()
        .expect("runtime");
    SessionContext::new_with_config_rt(
        with_write_concurrency(SessionConfig::new().with_target_partitions(4), concurrency),
        runtime,
    )
}

fn a_few_batches_ppm() -> u64 {
    let chunk = chunks(&change_ids()).swap_remove(0);
    let wanted = get_record_batch_memory_size(&chunk) * 5 / 2;
    u64::try_from(wanted * 1_000_000 / POOL + 1).expect("ppm")
}

fn spill_files(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        let Ok(entries) = std::fs::read_dir(folder) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                folders.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

async fn until(deadline: Duration, mut done: impl FnMut() -> bool) -> bool {
    let started = Instant::now();
    while started.elapsed() < deadline {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    done()
}

fn unchanged_rows() -> Vec<Row> {
    let mut rows: Vec<Row> = (0..600)
        .map(|id| (id, Some(format!("r{id}")), (id / 100) % 3))
        .collect();
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_bound_spills_the_hold_and_stores_the_rows_of_the_run_in_memory() {
    for mode in ["copy-on-write", "merge-on-read"] {
        let mut stored = Vec::new();
        for fraction_ppm in [0, a_few_batches_ppm()] {
            let spill = TempDir::new().expect("spill folder");
            let ctx = bounded_session(spill.path(), fraction_ppm);
            let executions = register_scripted(&ctx, &change_ids(), Ending::Done);
            let table = fixture(Shape { mode, ..PLAIN }).await;
            let probe = Arc::new(HoldProbe::default());
            let pushes = Arc::new(AtomicUsize::new(0));
            let instruments = MergeTestInstruments {
                residual_push: Some(Arc::clone(&pushes)),
                ..MergeTestInstruments::default()
            };
            MERGE_TEST_INSTRUMENTS
                .scope(
                    instruments,
                    HOLD_PROBE.scope(
                        Arc::clone(&probe),
                        execute_merge(&ctx, &table.catalog, &merge("changes")),
                    ),
                )
                .await
                .expect("MERGE over a held source");
            assert_eq!(
                executions.load(Ordering::SeqCst),
                1,
                "{mode}: one evaluation"
            );
            assert_eq!(probe.holds.load(Ordering::SeqCst), 1, "{mode}: held once");
            assert_eq!(
                pushes.load(Ordering::SeqCst),
                1,
                "{mode}: bounds from the hold"
            );
            let spilled = probe.spilled_partitions.load(Ordering::SeqCst);
            let in_memory = probe.memory_batches.load(Ordering::SeqCst);
            if fraction_ppm == 0 {
                assert_eq!(spilled, 0, "{mode}: no bound, no spill");
                assert!(in_memory >= 1, "{mode}: held in memory");
            } else {
                assert!(spilled >= 1, "{mode}: the small bound spills");
                assert!(
                    (1..CHUNKS).contains(&in_memory),
                    "{mode}: part held in memory, got {in_memory}"
                );
            }
            assert_eq!(spill_files(spill.path()), Vec::<PathBuf>::new(), "{mode}");
            stored.push(table.rows().await);
        }
        assert_eq!(stored[0], merged(), "{mode}: the in-memory run is right");
        assert_eq!(
            stored[1], stored[0],
            "{mode}: the spilled run stores the same rows"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_spill_files_are_gone_after_a_failure() {
    for mode in ["copy-on-write", "merge-on-read"] {
        let spill = TempDir::new().expect("spill folder");
        let ctx = bounded_session(spill.path(), 1);
        register_scripted(&ctx, &change_ids(), Ending::Fails);
        let table = fixture(Shape { mode, ..PLAIN }).await;
        let error = execute_merge(&ctx, &table.catalog, &merge("changes"))
            .await
            .expect_err("the source fails");
        assert!(
            error.to_string().contains("the planted source failure"),
            "{mode}: {error}"
        );
        assert_eq!(spill_files(spill.path()), Vec::<PathBuf>::new(), "{mode}");
        assert_eq!(table.rows().await, unchanged_rows(), "{mode}");

        let spill = TempDir::new().expect("spill folder");
        let ctx = bounded_session(spill.path(), 1);
        let mut twice = change_ids();
        twice.push(3);
        register_scripted(&ctx, &twice, Ending::Done);
        let table = fixture(Shape { mode, ..PLAIN }).await;
        let error = execute_merge(&ctx, &table.catalog, &merge("changes"))
            .await
            .expect_err("two source rows match one target row");
        assert!(
            error.to_string().contains("MERGE_CARDINALITY_VIOLATION"),
            "{mode}: {error}"
        );
        assert_eq!(spill_files(spill.path()), Vec::<PathBuf>::new(), "{mode}");
        assert_eq!(table.rows().await, unchanged_rows(), "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_spill_files_are_gone_after_a_cancellation() {
    for mode in ["copy-on-write", "merge-on-read"] {
        let spill = TempDir::new().expect("spill folder");
        let ctx = bounded_session(spill.path(), 1);
        register_scripted(&ctx, &change_ids(), Ending::Waits);
        let table = fixture(Shape { mode, ..PLAIN }).await;
        let spec = merge("changes");
        let statement = execute_merge(&ctx, &table.catalog, &spec);
        let root = spill.path().to_path_buf();
        tokio::select! {
            outcome = statement => panic!("{mode}: a waiting source ended the MERGE: {outcome:?}"),
            seen = until(Duration::from_secs(30), || !spill_files(&root).is_empty()) => {
                assert!(seen, "{mode}: the hold spilled before the cancellation");
            }
        }
        let gone = until(Duration::from_secs(30), || spill_files(&root).is_empty()).await;
        assert!(gone, "{mode}: left behind {:?}", spill_files(&root));
        assert_eq!(table.rows().await, unchanged_rows(), "{mode}");
    }
}

#[tokio::test]
async fn the_exemption_holds_every_source_whose_rows_can_change() {
    let ctx = SessionContext::new();
    let rows = batch(&change_ids(), "m", |id| (id / 100) % 3);
    ctx.register_table(
        "mem",
        Arc::new(MemTable::try_new(arrow_schema(), vec![vec![rows]]).expect("memory table")),
    )
    .expect("register");
    register_scripted(&ctx, &change_ids(), Ending::Done);
    ctx.sql("CREATE VIEW mem_view AS SELECT id, v FROM mem WHERE id > 3")
        .await
        .expect("view");
    let cells = [
        ("mem", true),
        ("(SELECT id, v FROM mem WHERE id > 3)", true),
        (
            "(SELECT id, count(*) AS n, min(v) AS v, max(part) AS p FROM mem GROUP BY id)",
            true,
        ),
        ("(SELECT id, sum(part) AS total FROM mem GROUP BY id)", true),
        ("(SELECT DISTINCT id FROM mem)", true),
        ("(SELECT id FROM mem UNION ALL SELECT id FROM mem)", true),
        (
            "(SELECT a.id, b.v FROM mem a JOIN mem b ON a.id = b.id)",
            true,
        ),
        ("(SELECT * FROM mem ORDER BY id)", true),
        ("(VALUES (1, 'a'), (2, 'b'))", true),
        ("mem_view", true),
        (
            "(SELECT id FROM mem WHERE id IN (SELECT id FROM mem))",
            true,
        ),
        ("changes", false),
        ("(SELECT * FROM mem LIMIT 5)", false),
        ("(SELECT * FROM mem ORDER BY id LIMIT 5)", false),
        (
            "(SELECT id, row_number() OVER (ORDER BY id) AS n FROM mem)",
            false,
        ),
        (
            "(SELECT part, first_value(id) AS id FROM mem GROUP BY part)",
            false,
        ),
        (
            "(SELECT part, array_agg(id) AS ids FROM mem GROUP BY part)",
            false,
        ),
        (
            "(SELECT part, sum(CAST(id AS DOUBLE)) AS t FROM mem GROUP BY part)",
            false,
        ),
        ("(SELECT part, avg(id) AS t FROM mem GROUP BY part)", false),
        (
            "(SELECT part, min(id) AS lo, max(v) AS hi, max(CAST(id AS DECIMAL(10, 2))) AS d \
             FROM mem GROUP BY part)",
            true,
        ),
        (
            "(SELECT part, min(to_timestamp_micros(id)) AS t, max(CAST(v AS BYTEA)) AS b, \
             min(id > 3) AS f, max(CAST('2026-12-25' AS DATE)) AS d FROM mem GROUP BY part)",
            true,
        ),
        (
            "(SELECT part, min(CAST(id AS DOUBLE)) AS m FROM mem GROUP BY part)",
            false,
        ),
        (
            "(SELECT part, max(CAST(id AS FLOAT)) AS m FROM mem GROUP BY part)",
            false,
        ),
        (
            "(SELECT part, max(make_array(id)) AS m FROM mem GROUP BY part)",
            false,
        ),
        (
            "(SELECT part, min(to_timestamp_nanos(id)) AS t FROM mem GROUP BY part)",
            false,
        ),
        ("(SELECT id, random() AS r FROM mem)", false),
        ("(SELECT id, now() AS ts FROM mem)", false),
        ("(SELECT id FROM mem WHERE random() > 0.5)", false),
        (
            "(SELECT id FROM mem WHERE id IN (SELECT id FROM changes))",
            false,
        ),
    ];
    for (source, expected) in cells {
        let plan = source_plan(&ctx.state(), source)
            .await
            .unwrap_or_else(|error| panic!("{source}: {error}"));
        assert_eq!(unchanging(&plan, VIEW_DEPTH), expected, "{source}: {plan}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unchanging_source_is_not_held_and_keeps_its_bounds_query() {
    for mode in ["copy-on-write", "merge-on-read"] {
        let spill = TempDir::new().expect("spill folder");
        let ctx = bounded_session(spill.path(), 1);
        let rows = batch(&change_ids(), "m", |id| (id / 100) % 3);
        ctx.register_table(
            "changes",
            Arc::new(MemTable::try_new(arrow_schema(), vec![vec![rows]]).expect("memory table")),
        )
        .expect("register");
        let table = fixture(Shape { mode, ..PLAIN }).await;
        let probe = Arc::new(HoldProbe::default());
        let pushes = Arc::new(AtomicUsize::new(0));
        let instruments = MergeTestInstruments {
            residual_push: Some(Arc::clone(&pushes)),
            ..MergeTestInstruments::default()
        };
        MERGE_TEST_INSTRUMENTS
            .scope(
                instruments,
                HOLD_PROBE.scope(
                    Arc::clone(&probe),
                    execute_merge(&ctx, &table.catalog, &merge("changes")),
                ),
            )
            .await
            .expect("MERGE over a memory table");
        assert_eq!(probe.holds.load(Ordering::SeqCst), 0, "{mode}: not held");
        assert_eq!(pushes.load(Ordering::SeqCst), 1, "{mode}: pruned as before");
        assert_eq!(table.rows().await, merged(), "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_the_disk_cannot_take_refuses_in_the_family_text() {
    let mut concurrency = WriteConcurrency::new(4).expect("writers");
    concurrency.resource_bounds.merge_source_ppm = 1;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(POOL)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()
        .expect("runtime");
    let ctx = SessionContext::new_with_config_rt(
        with_write_concurrency(SessionConfig::new().with_target_partitions(4), concurrency),
        runtime,
    );
    register_scripted(&ctx, &change_ids(), Ending::Done);
    let table = fixture(PLAIN).await;
    let error = execute_merge(&ctx, &table.catalog, &merge("changes"))
        .await
        .expect_err("no memory and no disk for the hold");
    let text = error.to_string();
    assert!(
        text.contains("REPARK: the MERGE holds its source in memory outside the memory pool")
            && text.contains("Raise `repark.merge.max-source-fraction` (0 = no bound)"),
        "{text}"
    );
    assert_eq!(table.rows().await, unchanged_rows());
}
