use std::collections::{BTreeSet, HashMap};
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

use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::{NamespaceIdent, TableCreation};

use super::operator_needs::{OPERATORS, RULES, Reach};
use crate::{CacheLevel, ReparkSession, apply_stack};

const HELD: [(&str, &str, &str); 14] = [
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
    (
        "a partitioned folder with a file at its root",
        "SELECT id, p FROM j",
        "ListedOnlyExec",
    ),
    (
        "an unordered window over a lazy cache",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l FROM c4",
        "LazyCacheExec",
    ),
    (
        "an unordered window over an Iceberg table",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l FROM ice.db.t",
        "ParallelWindowExec",
    ),
    (
        "an Iceberg metadata table",
        "SELECT count(*) FROM ice.db.\"t$snapshots\"",
        "IcebergMetadataScan",
    ),
];

const WRITES: [(&str, &str, &str); 1] = [(
    "an insert",
    "INSERT INTO ice.db.TARGET SELECT id, k FROM ice.db.t WHERE k <> 2",
    "IcebergCommitExec",
)];

const SELF_CHECKED: [(&str, &str); 2] = [
    (
        "a skipping limit",
        "SELECT id FROM t16 ORDER BY id LIMIT 5 OFFSET 3",
    ),
    (
        "a try_cast in a projection and a filter",
        "SELECT TRY_CAST(CAST(id AS VARCHAR) AS INT) AS t FROM t16 \
         WHERE TRY_CAST(CAST(k AS VARCHAR) AS INT) > 2",
    ),
];

struct Sources {
    session: ReparkSession,
    files: TempDir,
}

pub(super) async fn written(
    context: &SessionContext,
    dir: &Path,
    name: &str,
    files: i64,
    rows: i64,
) {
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
    listed(&session, files.path()).await;
    cached(&session).await;
    iceberg(&session, files.path()).await;
    Sources { session, files }
}

async fn listed(session: &ReparkSession, dir: &Path) {
    let root = dir.join("j");
    for (part, ids) in [("p=1", [1, 2]), ("p=2", [3, 4])] {
        let folder = root.join(part);
        std::fs::create_dir_all(&folder).unwrap_or_else(|error| panic!("j: {error}"));
        let lines = ids.map(|id| format!("{{\"id\": {id}}}")).join("\n");
        std::fs::write(folder.join("part-0.json"), lines + "\n")
            .unwrap_or_else(|error| panic!("j: {error}"));
    }
    std::fs::write(root.join("at-the-root.json"), "{\"id\": 99}\n")
        .unwrap_or_else(|error| panic!("j: {error}"));
    let frame = session
        .read_json_with_case_sensitivity(root.to_str().unwrap_or_default(), &HashMap::new(), false)
        .await
        .unwrap_or_else(|error| panic!("j: {error}"));
    session
        .context()
        .register_table("j", frame.into_view())
        .unwrap_or_else(|error| panic!("j: {error}"));
}

async fn cached(session: &ReparkSession) {
    let frame = session
        .sql("SELECT id, k FROM t4")
        .await
        .unwrap_or_else(|error| panic!("c4: {error}"));
    session
        .register_lazy_cache_view("c4", frame, (None, None), None, None, CacheLevel::Query)
        .await
        .unwrap_or_else(|error| panic!("c4: {error}"));
}

pub(super) async fn run(session: &ReparkSession, sql: &str) {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

pub(super) async fn created(session: &ReparkSession, root: &Path, name: &str) {
    let handle = session
        .catalogs_snapshot()
        .get("ice")
        .cloned()
        .unwrap_or_else(|| panic!("the ice catalog"));
    let namespace = NamespaceIdent::new("db".to_string());
    let exists = handle
        .namespace_exists(&namespace)
        .await
        .unwrap_or_else(|error| panic!("db: {error}"));
    if !exists {
        handle
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap_or_else(|error| panic!("db: {error}"));
    }
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "k", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let creation = TableCreation::builder()
        .name(name.to_string())
        .location(format!("{}/db/{name}", root.display()))
        .schema(schema)
        .format_version(FormatVersion::V2)
        .properties(HashMap::from([(
            "write.delete.mode".to_string(),
            "merge-on-read".to_string(),
        )]))
        .build();
    handle
        .create_table(&namespace, creation)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    session
        .refresh_catalog_provider("ice")
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
}

async fn iceberg(session: &ReparkSession, dir: &Path) {
    let root = dir.join("ice");
    std::fs::create_dir_all(&root).unwrap_or_else(|error| panic!("ice: {error}"));
    session
        .register_memory_catalog("ice", root.to_str().unwrap_or_default())
        .await
        .unwrap_or_else(|error| panic!("ice: {error}"));
    created(session, &root, "t").await;
    for (low, high) in [(1, 1000), (1001, 2000)] {
        run(
            session,
            &format!(
                "INSERT INTO ice.db.t SELECT value AS id, CAST(value % 7 AS INT) AS k \
                 FROM generate_series({low}, {high})"
            ),
        )
        .await;
    }
}

pub(super) fn text(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref()).indent(true).to_string()
}

pub(super) async fn planned(context: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    context
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

pub(super) fn second_pass(
    context: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    DefaultPhysicalPlanner::default()
        .optimize_physical_plan(plan, &context.state(), |_, _| {})
        .unwrap_or_else(|error| panic!("second pass: {error}"))
}

pub(super) async fn rows(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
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
    let listed: Vec<&str> = RULES.iter().map(|(_, _, shown)| *shown).collect();
    let checked = HELD
        .iter()
        .map(|(name, sql, _)| (*name, *sql))
        .chain(SELF_CHECKED);
    let mut seen = BTreeSet::new();
    for (name, sql) in checked {
        let first = planned(context, sql).await;
        for rule in state.physical_optimizers() {
            if !listed.contains(&rule.name()) {
                continue;
            }
            seen.insert(rule.name().to_string());
            let once = rule
                .optimize(Arc::clone(&first), state.config_options())
                .unwrap_or_else(|error| panic!("{name}: {}: {error}", rule.name()));
            if matches!(
                rule.name(),
                "nlj_build_side_reset" | "parallel_window" | "parallel_projection"
            ) {
                assert_eq!(
                    text(&once),
                    text(&first),
                    "{name}: {} changes its own output",
                    rule.name()
                );
            }
            let twice = rule
                .optimize(Arc::clone(&once), state.config_options())
                .unwrap_or_else(|error| panic!("{name}: {}: {error}", rule.name()));
            assert_eq!(
                text(&twice),
                text(&once),
                "{name}: {} changes what it made",
                rule.name()
            );
        }
    }
    assert_eq!(
        seen.len(),
        RULES.len(),
        "every listed rule runs in the session and is checked: {seen:?}"
    );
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
async fn guard_a_second_pass_keeps_the_plan_and_the_answer_of_a_stack() {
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

fn names(plan: &Arc<dyn ExecutionPlan>, into: &mut BTreeSet<String>) {
    plan.apply(|node| {
        into.insert(node.name().to_string());
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
}

async fn write_target(sources: &Sources, index: usize, passes: usize, sql: &str) -> String {
    let target = format!("w{index}p{passes}");
    let root = sources.files.path().join("ice");
    created(&sources.session, &root, &target).await;
    if !sql.starts_with("INSERT") {
        run(
            &sources.session,
            &format!("INSERT INTO ice.db.{target} SELECT id, k FROM ice.db.t"),
        )
        .await;
    }
    target
}

#[tokio::test]
async fn guard_a_second_pass_keeps_the_plan_and_the_stored_rows_of_each_write() {
    let sources = sources().await;
    let context = sources.session.context();
    let mut problems = Vec::new();
    for (index, (name, sql, operator)) in WRITES.iter().enumerate() {
        let mut stored = Vec::new();
        for passes in 1..=3 {
            let target = write_target(&sources, index, passes, sql).await;
            let sql = sql.replace("TARGET", &target);
            let first = planned(context, &sql).await;
            assert!(
                holds(&first, operator),
                "{name}: the first pass makes {operator}\n{}",
                text(&first)
            );
            let mut again = Arc::clone(&first);
            for pass in 2..=passes {
                again = second_pass(context, again);
                if text(&again) != text(&first) {
                    problems.push(format!(
                        "{name}: pass {pass} changes the plan\n{}\nfrom\n{}",
                        text(&again),
                        text(&first)
                    ));
                }
            }
            collect(again, context.task_ctx())
                .await
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let read = format!("SELECT id, k FROM ice.db.{target}");
            stored.push(rows(context, planned(context, &read).await).await);
        }
        assert!(!stored[0].is_empty(), "{name}: the write stores rows");
        for passes in 2..=3 {
            if stored[passes - 1] != stored[0] {
                problems.push(format!("{name}: {passes} passes store other rows"));
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test]
async fn guard_the_held_plans_hold_every_operator_a_pass_of_the_session_reaches() {
    let sources = sources().await;
    let session = &sources.session;
    let context = session.context();
    let mut held = BTreeSet::new();
    for (_, sql, _) in HELD {
        names(&planned(context, sql).await, &mut held);
    }
    let frame = session
        .sql("SELECT id, k FROM t4")
        .await
        .unwrap_or_else(|error| panic!("frame: {error}"));
    let stacked = apply_stack(frame, 2, 0, None)
        .unwrap_or_else(|error| panic!("stack: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("plan: {error}"));
    names(&stacked, &mut held);
    for (index, (_, sql, _)) in WRITES.iter().enumerate() {
        let target = write_target(&sources, index, 9, sql).await;
        names(
            &planned(context, &sql.replace("TARGET", &target)).await,
            &mut held,
        );
    }
    for (name, _, _, reach) in OPERATORS {
        match reach {
            Reach::Held => assert!(
                held.contains(*name),
                "{name} is listed as reached by a pass, and no held plan holds it"
            ),
            Reach::NotHeld(reason) => {
                assert!(!reason.is_empty(), "{name} names no reason");
                assert!(
                    !held.contains(*name),
                    "{name} is in a held plan: list it as held"
                );
            }
        }
    }
}
