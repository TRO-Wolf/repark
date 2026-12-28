use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::MemTable;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect, displayable};
use datafusion::physical_planner::DefaultPhysicalPlanner;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use tempfile::TempDir;

use crate::{ReparkSession, apply_stack};

const HELD: [(&str, &str, &str); 8] = [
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
        "two windows over one partition, projected",
        "SELECT first_value(id) OVER () + 1 AS f, last_value(id) OVER () * 2 AS l FROM t4",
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

fn held_in_memory(context: &SessionContext, name: &str, parts: i64, rows: i64) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let partitions = (0..parts)
        .map(|part| {
            let low = part * rows + 1;
            let ids = Int64Array::from_iter_values(low..low + rows);
            vec![
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])
                    .unwrap_or_else(|error| panic!("{name}: {error}")),
            ]
        })
        .collect();
    let table =
        MemTable::try_new(schema, partitions).unwrap_or_else(|error| panic!("{name}: {error}"));
    context
        .register_table(name, Arc::new(table))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
}

async fn sources() -> Sources {
    let session = ReparkSession::builder()
        .target_partitions(16)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let files = tempfile::tempdir().unwrap_or_else(|error| panic!("files: {error}"));
    written(session.context(), files.path(), "t16", 16, 2).await;
    written(session.context(), files.path(), "t4", 4, 20_000).await;
    held_in_memory(session.context(), "m4", 4, 20_000);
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
        let second = second_pass(context, Arc::clone(&first));
        assert_eq!(
            text(&second),
            text(&first),
            "{name}: a second pass changes the plan"
        );
        let once = rows(context, planned(context, sql).await).await;
        let twice = rows(context, second_pass(context, planned(context, sql).await)).await;
        assert_eq!(twice, once, "{name}: a second pass changes the answer");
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
