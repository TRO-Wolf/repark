use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, PlanProperties, SchedulingType,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    SendableRecordBatchStream, collect, displayable,
};
use datafusion::physical_planner::DefaultPhysicalPlanner;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use tempfile::TempDir;

use crate::{ReparkSession, apply_stack};

const HELD: [(&str, &str, &str); 10] = [
    (
        "a scalar subquery",
        "SELECT id, (SELECT max(id) FROM t16) AS m FROM t16",
        "NljBuildSideExec",
    ),
    (
        "a count over a scalar subquery",
        "SELECT count(*) FROM (SELECT id, (SELECT max(id) FROM t16) AS m FROM t16) z",
        "NljBuildSideExec",
    ),
    (
        "a scalar subquery over four files",
        "SELECT id, (SELECT max(id) FROM t4) AS m FROM t4",
        "NljBuildSideExec",
    ),
    (
        "a non-equi join",
        "SELECT a.id, b.id AS bi FROM t16 a JOIN t16 b ON a.id < b.id",
        "NljBuildSideExec",
    ),
    (
        "a left non-equi join",
        "SELECT a.id, b.id AS bi FROM t16 a LEFT JOIN t16 b ON a.id < b.id - 30",
        "NljBuildSideExec",
    ),
    (
        "an unordered window over four files",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l, \
         nth_value(id, 20000) OVER () AS n FROM t4",
        "ParallelWindowExec",
    ),
    (
        "an unordered window over four partitions held in memory",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l, \
         nth_value(id, 20000) OVER () AS n FROM m4",
        "ParallelWindowExec",
    ),
    (
        "an unordered window over a scan that does not yield by itself",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l, \
         nth_value(id, 20000) OVER () AS n FROM u4",
        "ParallelWindowExec",
    ),
    (
        "two windows over one partition, projected",
        "SELECT first_value(id) OVER () + 1 AS f, last_value(id) OVER () * 2 AS l FROM t4",
        "ParallelProjectionExec",
    ),
    (
        "two windows over a scan that does not yield by itself, projected",
        "SELECT first_value(id) OVER () + 1 AS f, last_value(id) OVER () * 2 AS l FROM u4",
        "ParallelProjectionExec",
    ),
];

struct Sources {
    session: ReparkSession,
    _files: TempDir,
}

async fn written(context: &SessionContext, dir: &Path, name: &str, files: i64, rows: i64) {
    let folder = dir.join(name);
    std::fs::create_dir_all(&folder).unwrap_or_else(|error| panic!("{name}: {error}"));
    for file in 0..files {
        let low = file * rows + 1;
        let high = low + rows - 1;
        let path = folder.join(format!("part-{file:02}.parquet"));
        context
            .sql(&format!(
                "SELECT value AS id, value % 7 AS k FROM generate_series({low}, {high})"
            ))
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .write_parquet(
                path.to_str().unwrap_or_default(),
                DataFrameWriteOptions::new().with_single_file_output(true),
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
    }
    context
        .register_parquet(
            name,
            folder.to_str().unwrap_or_default(),
            ParquetReadOptions::default(),
        )
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
}

#[derive(Debug, Default)]
struct Watch {
    ticks: AtomicUsize,
    spans: Mutex<Vec<(usize, usize)>>,
}

#[derive(Debug)]
struct Uncooperative {
    partitions: Vec<Vec<RecordBatch>>,
    watch: Option<Arc<Watch>>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for Uncooperative {
    fn fmt_as(&self, _: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "Uncooperative")
    }
}

impl ExecutionPlan for Uncooperative {
    fn name(&self) -> &'static str {
        "Uncooperative"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let batches = self.partitions.get(partition).cloned().unwrap_or_default();
        let last = batches.len().saturating_sub(1);
        let watch = self.watch.clone();
        let mut first = 0;
        let read = batches.into_iter().enumerate().map(move |(index, batch)| {
            if let Some(watch) = &watch {
                let now = watch.ticks.load(Ordering::SeqCst);
                if index == 0 {
                    first = now;
                }
                if index == last {
                    watch
                        .spans
                        .lock()
                        .unwrap_or_else(|error| panic!("spans: {error}"))
                        .push((first, now));
                }
            }
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(self.properties.eq_properties.schema()),
            futures::stream::iter(read),
        )))
    }
}

#[derive(Debug)]
struct UncooperativeTable {
    schema: SchemaRef,
    partitions: Vec<Vec<RecordBatch>>,
    watch: Option<Arc<Watch>>,
}

#[async_trait]
impl TableProvider for UncooperativeTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns: Vec<usize> = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&columns)?);
        let mut partitions = Vec::with_capacity(self.partitions.len());
        for batches in &self.partitions {
            let mut projected = Vec::with_capacity(batches.len());
            for batch in batches {
                projected.push(batch.project(&columns)?);
            }
            partitions.push(projected);
        }
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partitions.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::NonCooperative);
        Ok(Arc::new(Uncooperative {
            partitions,
            watch: self.watch.clone(),
            properties: Arc::new(properties),
        }))
    }
}

fn numbered(parts: i64, batches: i64, rows: i64) -> (SchemaRef, Vec<Vec<RecordBatch>>) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let partitions = (0..parts)
        .map(|part| {
            (0..batches)
                .map(|batch| {
                    let low = (part * batches + batch) * rows + 1;
                    let ids = Int64Array::from_iter_values(low..low + rows);
                    RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])
                        .unwrap_or_else(|error| panic!("numbered: {error}"))
                })
                .collect()
        })
        .collect();
    (schema, partitions)
}

async fn sources() -> Sources {
    let session = ReparkSession::builder()
        .target_partitions(16)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let files = tempfile::tempdir().unwrap_or_else(|error| panic!("files: {error}"));
    written(session.context(), files.path(), "t16", 16, 2).await;
    written(session.context(), files.path(), "t4", 4, 20_000).await;
    let context = session.context();
    let (schema, partitions) = numbered(4, 1, 20_000);
    let held = MemTable::try_new(schema, partitions).unwrap_or_else(|error| panic!("m4: {error}"));
    let (schema, partitions) = numbered(4, 200, 100);
    let unheld = UncooperativeTable {
        schema,
        partitions,
        watch: None,
    };
    let tables: [(&str, Arc<dyn TableProvider>); 2] =
        [("m4", Arc::new(held)), ("u4", Arc::new(unheld))];
    for (name, table) in tables {
        context
            .register_table(name, table)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
    }
    Sources {
        session,
        _files: files,
    }
}

fn text(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref()).indent(true).to_string()
}

async fn planned(context: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    context
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn second_pass(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    DefaultPhysicalPlanner::default()
        .optimize_physical_plan(plan, &context.state(), |_, _| {})
        .unwrap_or_else(|error| panic!("second pass: {error}"))
}

async fn rows(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
    let batches = collect(plan, context.task_ctx())
        .await
        .unwrap_or_else(|error| panic!("collect: {error}"));
    let mut found = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let values: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| {
                    array_value_to_string(column, row).unwrap_or_else(|error| panic!("{error}"))
                })
                .collect();
            found.push(values.join("|"));
        }
    }
    found.sort_unstable();
    found
}

fn holds(plan: &Arc<dyn ExecutionPlan>, operator: &str) -> bool {
    plan.exists(|node| Ok(node.name() == operator))
        .unwrap_or_else(|error| panic!("walk: {error}"))
}

fn wrappers_over_many_partitions(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut found = 0;
    plan.apply(|node| {
        if node.name() == "NljBuildSideExec"
            && node.children()[0].output_partitioning().partition_count() > 1
        {
            found += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
    found
}

#[tokio::test]
async fn a_second_pass_keeps_the_plan_and_the_answer_of_each_operator_of_reparks() {
    let sources = sources().await;
    let context = sources.session.context();
    for (name, sql, operator) in HELD {
        let first = planned(context, sql).await;
        assert!(
            holds(&first, operator),
            "{name}: the first pass makes {operator}"
        );
        let once = rows(context, planned(context, sql).await).await;
        let mut again = Arc::clone(&first);
        for pass in 2..=3 {
            again = second_pass(context, again);
            assert_eq!(
                text(&again),
                text(&first),
                "{name}: pass {pass} changes the plan"
            );
            let mut fresh = planned(context, sql).await;
            for _ in 1..pass {
                fresh = second_pass(context, fresh);
            }
            assert_eq!(
                rows(context, fresh).await,
                once,
                "{name}: pass {pass} changes the answer"
            );
        }
    }
}

#[tokio::test]
async fn the_window_lets_other_tasks_run_while_it_reads_a_scan_that_does_not_yield() {
    let sources = sources().await;
    let context = sources.session.context();
    let watch = Arc::new(Watch::default());
    let (schema, partitions) = numbered(2, 1000, 1);
    let table = UncooperativeTable {
        schema,
        partitions,
        watch: Some(Arc::clone(&watch)),
    };
    context
        .register_table("y2", Arc::new(table))
        .unwrap_or_else(|error| panic!("y2: {error}"));
    let sql = "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l FROM y2";
    let plan = planned(context, sql).await;
    assert!(
        holds(&plan, "ParallelWindowExec"),
        "the first pass makes ParallelWindowExec"
    );
    let done = Arc::new(AtomicBool::new(false));
    let ticker = tokio::spawn({
        let watch = Arc::clone(&watch);
        let done = Arc::clone(&done);
        async move {
            while !done.load(Ordering::SeqCst) {
                watch.ticks.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
            }
        }
    });
    let answer = rows(context, plan).await;
    done.store(true, Ordering::SeqCst);
    ticker
        .await
        .unwrap_or_else(|error| panic!("ticker: {error}"));
    assert_eq!(answer.len(), 2000, "the window reads every row");
    let spans = watch
        .spans
        .lock()
        .unwrap_or_else(|error| panic!("spans: {error}"))
        .clone();
    assert_eq!(spans.len(), 2, "each partition is read once");
    for (first, last) in spans {
        assert!(
            last > first,
            "another task runs while a partition of 1000 batches is read: ticks {first} to {last}"
        );
    }
}

#[tokio::test]
async fn every_rule_of_reparks_leaves_its_own_output_alone() {
    let sources = sources().await;
    let context = sources.session.context();
    let state = context.state();
    for (name, sql, _) in HELD {
        let first = planned(context, sql).await;
        for rule in state.physical_optimizers() {
            if !matches!(
                rule.name(),
                "nlj_build_side_reset" | "parallel_window" | "parallel_projection"
            ) {
                continue;
            }
            let again = rule
                .optimize(Arc::clone(&first), state.config_options())
                .unwrap_or_else(|error| panic!("{name}: {}: {error}", rule.name()));
            assert_eq!(
                text(&again),
                text(&first),
                "{name}: {} changes its own output",
                rule.name()
            );
        }
    }
}

#[tokio::test]
async fn a_non_equi_join_whose_sides_datafusion_swaps_keeps_its_answer() {
    let sources = sources().await;
    let context = sources.session.context();
    let sql = "SELECT a.id, b.id AS bi FROM t16 a JOIN t16 b ON a.id < b.id AND b.id <= a.id + 2";
    let once = rows(context, planned(context, sql).await).await;
    assert_eq!(once.len(), 61, "the join gives 61 rows");
    for passes in 2..=4 {
        let mut plan = planned(context, sql).await;
        for _ in 1..passes {
            plan = second_pass(context, plan);
        }
        assert_eq!(
            wrappers_over_many_partitions(&plan),
            0,
            "{passes} passes: a reset build side reads one partition"
        );
        assert_eq!(
            rows(context, plan).await,
            once,
            "{passes} passes change the answer"
        );
    }
}

#[tokio::test]
async fn a_second_pass_keeps_the_plan_and_the_answer_of_a_stack() {
    let sources = sources().await;
    let session = &sources.session;
    let context = session.context();
    let stacked = || async {
        let frame = session
            .sql("SELECT id, k FROM t4")
            .await
            .unwrap_or_else(|error| panic!("frame: {error}"));
        apply_stack(frame, 2, 0, None)
            .unwrap_or_else(|error| panic!("stack: {error}"))
            .create_physical_plan()
            .await
            .unwrap_or_else(|error| panic!("plan: {error}"))
    };
    let first = stacked().await;
    assert!(
        holds(&first, "UnpivotExec"),
        "the first pass makes UnpivotExec"
    );
    let second = second_pass(context, Arc::clone(&first));
    assert_eq!(
        text(&second),
        text(&first),
        "a second pass changes the plan"
    );
    let once = rows(context, stacked().await).await;
    let twice = rows(context, second_pass(context, stacked().await)).await;
    assert_eq!(once.len(), 160_000, "two rows for each of 80000");
    assert_eq!(twice, once, "a second pass changes the answer");
}
