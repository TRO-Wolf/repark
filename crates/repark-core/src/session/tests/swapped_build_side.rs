use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::datasource::TableType;
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    SendableRecordBatchStream, collect,
};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use tempfile::TempDir;

use super::second_pass::{planned, rows, second_pass, text, written};
use crate::nlj_build_reset::{BuildSidePolicy, NljBuildSideExec};
use crate::{ReparkSession, pool_refusal_log};

const BAND: &str = "a.id < b.id AND b.id <= a.id + 2";

const JOINS: [(&str, &str); 6] = [
    ("inner", "JOIN"),
    ("left", "LEFT JOIN"),
    ("right", "RIGHT JOIN"),
    ("full", "FULL JOIN"),
    ("semi", "LEFT SEMI JOIN"),
    ("anti", "LEFT ANTI JOIN"),
];

fn body(table: &str, join: &str) -> String {
    let columns = if join.contains("SEMI") || join.contains("ANTI") {
        "a.id AS ai"
    } else {
        "a.id AS ai, b.id AS bi"
    };
    format!("SELECT {columns} FROM {table} a {join} {table} b ON {BAND}")
}

async fn sixteen_files() -> (ReparkSession, TempDir) {
    let session = ReparkSession::builder()
        .target_partitions(16)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let files = tempfile::tempdir().unwrap_or_else(|error| panic!("files: {error}"));
    written(session.context(), files.path(), "t16", 16, 4).await;
    (session, files)
}

fn joins(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    let mut found = Vec::new();
    plan.apply(|node| {
        if node.is::<NestedLoopJoinExec>() {
            found.push(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
    found
}

fn wrappers(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut found = 0;
    plan.apply(|node| {
        if node.is::<NljBuildSideExec>() {
            found += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
    found
}

fn the_join(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let found = joins(plan);
    assert_eq!(found.len(), 1, "one nested-loop join in\n{}", text(plan));
    Arc::clone(&found[0])
}

fn sides(join: &Arc<dyn ExecutionPlan>) -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
    let children = join.children();
    (Arc::clone(children[0]), Arc::clone(children[1]))
}

fn assert_build_side_only(plan: &Arc<dyn ExecutionPlan>, probe_partitions: usize, case: &str) {
    for join in joins(plan) {
        let (build, probe) = sides(&join);
        assert_eq!(
            wrappers(&build),
            1,
            "{case}: the build side holds one wrapper\n{}",
            text(plan)
        );
        assert_eq!(
            wrappers(&probe),
            0,
            "{case}: the probe side holds no wrapper\n{}",
            text(plan)
        );
        assert_eq!(
            probe.output_partitioning().partition_count(),
            probe_partitions,
            "{case}: the probe side reads as many partitions as the first pass's\n{}",
            text(plan)
        );
    }
}

#[tokio::test]
async fn a_swapped_join_runs_its_probe_side_on_its_own_partitions_after_every_later_pass() {
    let (session, _files) = sixteen_files().await;
    let context = session.context();
    for (name, join) in JOINS {
        let rows_of = body("t16", join);
        let count_of = format!("SELECT count(*) AS c FROM ({rows_of}) q");
        for (form, sql) in [("rows", rows_of), ("count", count_of)] {
            let first = planned(context, &sql).await;
            let (_, probe) = sides(&the_join(&first));
            let probe_partitions = probe.output_partitioning().partition_count();
            assert_eq!(
                probe_partitions, 16,
                "{name} {form}: the first pass reads 16 files"
            );
            let once = rows(context, planned(context, &sql).await).await;
            let mut reader = None;
            for passes in 2..=4 {
                let mut plan = planned(context, &sql).await;
                for _ in 1..passes {
                    plan = second_pass(context, plan);
                }
                let case = format!("{name} {form}, {passes} passes");
                assert_build_side_only(&plan, probe_partitions, &case);
                assert_eq!(
                    rows(context, Arc::clone(&plan)).await,
                    once,
                    "{case}: the answer"
                );
                match &reader {
                    None => {
                        assert_ne!(
                            text(&plan),
                            text(&first),
                            "{case}: the reader's pass swaps the join's sides"
                        );
                        reader = Some(text(&plan));
                    }
                    Some(swapped) => {
                        assert_eq!(
                            &text(&plan),
                            swapped,
                            "{case}: a further pass keeps the plan"
                        );
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
struct PlannedView {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl TableProvider for PlannedView {
    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let fresh = reset_plan_states(Arc::clone(&self.plan))?;
        let Some(columns) = projection else {
            return Ok(fresh);
        };
        let schema = fresh.schema();
        let exprs: Vec<ProjectionExpr> = columns
            .iter()
            .map(|&index| ProjectionExpr {
                expr: Arc::new(Column::new(schema.field(index).name(), index)),
                alias: schema.field(index).name().clone(),
            })
            .collect();
        Ok(Arc::new(ProjectionExec::try_new(exprs, fresh)?))
    }
}

const READS: [&str; 6] = [
    "SELECT count(*) FROM SRC",
    "SELECT * FROM SRC ORDER BY ai, bi LIMIT 7",
    "SELECT ai, count(*) AS n FROM SRC GROUP BY ai",
    "SELECT ai, bi, row_number() OVER (ORDER BY ai, bi) AS r FROM SRC",
    "SELECT z.ai, c.k FROM SRC JOIN t16 c ON z.ai = c.id",
    "SELECT max(ai) AS m FROM SRC UNION ALL SELECT max(id) AS m FROM t16",
];

#[tokio::test]
async fn every_read_of_a_view_over_a_swapped_join_answers_as_the_direct_read() {
    let (session, _files) = sixteen_files().await;
    let context = session.context();
    for (name, join) in JOINS
        .iter()
        .filter(|(_, join)| !join.contains("SEMI") && !join.contains("ANTI"))
    {
        let sql = body("t16", join);
        let view = PlannedView {
            plan: planned(context, &sql).await,
        };
        context
            .register_table("z", Arc::new(view))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        for read in READS {
            let through = read.replace("SRC", "z");
            let direct = read.replace("SRC", &format!("({sql}) z"));
            let plan = planned(context, &through).await;
            let case = format!("{name}: {through}");
            assert_build_side_only(&plan, 16, &case);
            assert_eq!(
                rows(context, plan).await,
                rows(context, planned(context, &direct).await).await,
                "{case}: the answer"
            );
        }
        context
            .deregister_table("z")
            .unwrap_or_else(|error| panic!("{name}: {error}"));
    }
}

#[derive(Debug)]
struct Counted {
    input: Arc<dyn ExecutionPlan>,
    executes: Arc<Vec<AtomicUsize>>,
}

impl Counted {
    fn over(input: Arc<dyn ExecutionPlan>) -> (Arc<dyn ExecutionPlan>, Arc<Vec<AtomicUsize>>) {
        let partitions = input.output_partitioning().partition_count();
        let executes = Arc::new((0..partitions).map(|_| AtomicUsize::new(0)).collect());
        let counted = Arc::new(Self {
            input,
            executes: Arc::clone(&executes),
        });
        (counted, executes)
    }
}

impl DisplayAs for Counted {
    fn fmt_as(&self, _: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "Counted")
    }
}

impl ExecutionPlan for Counted {
    fn name(&self) -> &'static str {
        "Counted"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children
            .into_iter()
            .next()
            .unwrap_or_else(|| Arc::clone(&self.input));
        Ok(Arc::new(Self {
            input,
            executes: Arc::clone(&self.executes),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if let Some(count) = self.executes.get(partition) {
            count.fetch_add(1, Ordering::SeqCst);
        }
        self.input.execute(partition, context)
    }
}

type Counts = Arc<Vec<AtomicUsize>>;

fn counted_sides(plan: Arc<dyn ExecutionPlan>) -> (Arc<dyn ExecutionPlan>, Counts, Counts) {
    let mut probe_counts = None;
    let mut build_counts = None;
    let plan = plan
        .transform_up(|node| {
            if !node.is::<NestedLoopJoinExec>() {
                return Ok(Transformed::no(node));
            }
            let (build, probe) = sides(&node);
            let wrapper = build
                .downcast_ref::<NljBuildSideExec>()
                .unwrap_or_else(|| panic!("the build side is the wrapper itself"));
            let (inner, inner_runs) = Counted::over(Arc::clone(wrapper.children()[0]));
            let build = Arc::clone(&build).with_new_children(vec![inner])?;
            let (probe, probe_runs) = Counted::over(probe);
            build_counts = Some(inner_runs);
            probe_counts = Some(probe_runs);
            node.with_new_children(vec![build, probe])
                .map(Transformed::yes)
        })
        .data()
        .unwrap_or_else(|error| panic!("count: {error}"));
    (
        plan,
        probe_counts.unwrap_or_else(|| panic!("no join to count")),
        build_counts.unwrap_or_else(|| panic!("no join to count")),
    )
}

const POOL_BYTES: usize = 4 * 1024 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forced_fallback_in_a_swapped_left_join_refuses_and_never_reexecutes_the_probe_side() {
    let roomy = ReparkSession::builder()
        .target_partitions(16)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let files = tempfile::tempdir().unwrap_or_else(|error| panic!("files: {error}"));
    written(roomy.context(), files.path(), "tb", 16, 50_000).await;
    let tight = ReparkSession::builder()
        .memory_limit_bytes(POOL_BYTES)
        .target_partitions(16)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let context: &SessionContext = tight.context();
    context
        .register_parquet(
            "tb",
            files.path().join("tb").to_str().unwrap_or_default(),
            ParquetReadOptions::default(),
        )
        .await
        .unwrap_or_else(|error| panic!("tb: {error}"));
    let sql = body("tb", "RIGHT JOIN");
    let first = planned(context, &sql).await;
    let first_join = the_join(&first);
    let first_join = first_join
        .downcast_ref::<NestedLoopJoinExec>()
        .unwrap_or_else(|| panic!("a nested-loop join"));
    assert_eq!(
        format!("{:?}", first_join.join_type()),
        "Right",
        "the first pass keeps the user's right join"
    );
    let plan = second_pass(context, first);
    let join = the_join(&plan);
    let swapped = join
        .downcast_ref::<NestedLoopJoinExec>()
        .unwrap_or_else(|| panic!("a nested-loop join"));
    assert_eq!(
        format!("{:?}", swapped.join_type()),
        "Left",
        "the reader's pass swaps it into a left join\n{}",
        text(&plan)
    );
    assert_build_side_only(&plan, 16, "the swapped left join");
    let (build, _) = sides(&join);
    let wrapper = build
        .downcast_ref::<NljBuildSideExec>()
        .unwrap_or_else(|| panic!("the build side is the wrapper itself\n{}", text(&plan)));
    assert_eq!(
        wrapper.policy(),
        BuildSidePolicy::RefuseFallback,
        "a left join over 16 probe partitions refuses its fallback"
    );
    let (plan, probe_runs, inner_runs) = counted_sides(plan);
    let outcome = collect(plan, context.task_ctx()).await;
    let pool: Arc<dyn MemoryPool> = Arc::clone(&context.runtime_env().memory_pool);
    let refusals = pool_refusal_log(pool.as_ref())
        .unwrap_or_else(|| panic!("a bounded session carries a refusal log"))
        .refusals();
    assert!(
        refusals >= 1,
        "the pool must refuse the build side, or the test passes vacuously"
    );
    let Err(error) = outcome else {
        panic!("a left join over 16 probe partitions must not spill its build side");
    };
    let message = error.to_string();
    assert!(
        message.to_lowercase().contains("resources exhausted") && message.contains("fair("),
        "the refusal is the pool's typed refusal, got: {message}"
    );
    assert!(
        message.contains("the bounded memory pool refused this plan"),
        "the refusal is the wrapper's, got: {message}"
    );
    assert!(
        !message.to_lowercase().contains("panic"),
        "no panic payload, got: {message}"
    );
    let probe_executes: Vec<usize> = probe_runs
        .iter()
        .map(|count| count.load(Ordering::SeqCst))
        .collect();
    assert!(
        probe_executes.iter().all(|&count| count <= 1),
        "no probe partition is executed twice: {probe_executes:?}"
    );
    assert_eq!(
        inner_runs
            .iter()
            .map(|count| count.load(Ordering::SeqCst))
            .sum::<usize>(),
        1,
        "the build side is read once: the fallback is refused before it reads again"
    );
    drop(roomy);
}
