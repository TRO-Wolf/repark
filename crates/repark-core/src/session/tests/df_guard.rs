//! Pins for the two DataFusion 54.1 guards in `session/df_guards.rs`.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{
    ApplyOrder, Optimizer, OptimizerConfig, OptimizerContext, OptimizerRule,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::{ExecutionPlan, collect};

use super::super::df_guards::wrap_leaf_rule_for_test;
use crate::ReparkSession;

/// A bare session carries the scalar-subquery guard in its core defaults.
#[tokio::test]
async fn bare_session_without_extension_carries_df_54_1_subquery_guard() {
    let session = ReparkSession::new().unwrap();
    let options = session.context().copied_config().options().clone();
    assert!(
        !options
            .optimizer
            .enable_physical_uncorrelated_scalar_subquery,
        "a no-extension session must force the pre-54 scalar-subquery rewrite (DF-54.1 guard)"
    );
}

/// The leaf-pushdown flag stays enabled; the wrapper scopes failures to `Unnest` paths.
#[tokio::test]
async fn bare_session_keeps_leaf_expression_pushdown_enabled() {
    let session = ReparkSession::new().unwrap();
    let options = session.context().copied_config().options().clone();
    assert!(
        options.optimizer.enable_leaf_expression_pushdown,
        "guard 2 is a scoped RULE, not a blanket flag — the flag must stay DataFusion's default"
    );
}

/// The wrapper replaces `push_down_leaf_projections` under the same name and order; the three
/// `repark_*` subquery rules splice in at their pinned slots (DF-SUBQUERY-1), checked below.
#[tokio::test]
async fn bare_session_without_extension_scopes_leaf_projection_pushdown() {
    let session = ReparkSession::new().unwrap();
    let state = session.context().state();
    let installed: Vec<String> = state
        .optimizers()
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let stock: Vec<String> = datafusion::optimizer::Optimizer::new()
        .rules
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let mut expected = stock.clone();
    let scalar_to_join = expected
        .iter()
        .position(|name| name == "scalar_subquery_to_join")
        .expect("scalar_subquery_to_join is a stock rule");
    expected.splice(
        scalar_to_join..scalar_to_join,
        [
            "repark_projection_exists".to_string(),
            "repark_scalar_subquery_guard".to_string(),
        ],
    );
    expected.insert(
        scalar_to_join + 3,
        "repark_strip_scalar_nullable".to_string(),
    );
    let decorrelate_lateral = expected
        .iter()
        .position(|name| name == "decorrelate_lateral_join")
        .expect("decorrelate_lateral_join is a stock rule");
    expected.insert(
        decorrelate_lateral,
        "repark_lateral_projection_hoist".to_string(),
    );
    let decorrelate_predicate = expected
        .iter()
        .position(|name| name == "decorrelate_predicate_subquery")
        .expect("decorrelate_predicate_subquery is a stock rule");
    expected.insert(
        decorrelate_predicate,
        "repark_ungrouped_subquery_predicate".to_string(),
    );
    expected.insert(decorrelate_predicate, "repark_not_in_subquery".to_string());
    let simplify = expected
        .iter()
        .position(|name| name == "simplify_expressions")
        .expect("simplify_expressions is a stock rule");
    expected.insert(simplify + 1, "signed_zero_literals".to_string());
    expected.insert(simplify, "signed_zero_literals".to_string());
    expected.insert(simplify, "repark_cast_shield".to_string());
    expected.insert(simplify, "repark_scalar_subquery_nullability".to_string());
    expected.insert(0, "repark_strip_attribute_ids".to_string());
    expected.push("signed_zero_keys".to_string());
    expected.push("repark_cast_shield".to_string());
    expected.push("repark_stats_barrier".to_string());
    assert_eq!(
        installed, expected,
        "the id strip first, then the DataFusion rule list plus repark's subquery, signed-zero, cast-shield and stats-barrier rules"
    );
    let wrapped = state
        .optimizers()
        .iter()
        .find(|rule| rule.name() == "push_down_leaf_projections")
        .map(|rule| format!("{rule:?}"))
        .expect("the leaf-projection rule must still be in the list");
    assert!(
        wrapped.contains("UnnestSafeLeafProjectionPushdown")
            && wrapped.contains("PushDownLeafProjections"),
        "the rule under that name must be repark's wrapper AROUND DataFusion's rule, got {wrapped}"
    );
}

/// A plan without `Unnest` remains byte-identical to stock DataFusion.
#[tokio::test]
async fn a_plan_without_unnest_keeps_the_stock_leaf_pushdown() {
    const QUERY: &str = "SELECT t.s['f1'] AS a FROM \
         (SELECT {'f1': value, 'f2': value} AS s, value AS k FROM generate_series(1,3)) t \
         WHERE t.k > 1";
    let stock = datafusion::prelude::SessionContext::new();
    let stock_plan = stock
        .sql(QUERY)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap()
        .display_indent()
        .to_string();
    assert!(
        stock_plan.contains("__datafusion_extracted"),
        "the fixture must be a plan the rule actually fires on: {stock_plan}"
    );
    let session = ReparkSession::new().unwrap();
    let repark_plan = session
        .sql(QUERY)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap()
        .display_indent()
        .to_string();
    assert_eq!(
        repark_plan, stock_plan,
        "a plan with no Unnest must optimize exactly as stock DataFusion does"
    );
}

/// An `Unnest` plan the rule can rewrite remains optimized like stock DataFusion; scope is by
/// failure, not shape.
#[tokio::test]
async fn an_unnest_plan_the_rule_can_rewrite_still_gets_leaf_pushdown() {
    const QUERY: &str = "SELECT t.s['f1'] AS a, x.u FROM \
         (SELECT {'f1': value, 'f2': value} AS s, value AS k FROM generate_series(1,3)) t, \
         (SELECT unnest([1,2]) AS u) x WHERE t.k > 1";
    let stock = datafusion::prelude::SessionContext::new();
    let stock_plan = stock
        .sql(QUERY)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap()
        .display_indent()
        .to_string();
    assert!(
        stock_plan.contains("Unnest:") && stock_plan.contains("__datafusion_extracted"),
        "the fixture must carry BOTH an Unnest and a fired extraction: {stock_plan}"
    );
    let session = ReparkSession::new().unwrap();
    let repark_plan = session
        .sql(QUERY)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap()
        .display_indent()
        .to_string();
    assert_eq!(
        repark_plan, stock_plan,
        "an Unnest in the subtree is not by itself a reason to decline the optimization"
    );
}

/// An explicit `false` still disables both leaf-pushdown passes through the wrapped rule.
#[tokio::test]
async fn explicit_conf_can_still_disable_leaf_expression_pushdown() {
    let session = ReparkSession::builder()
        .config(
            "datafusion.optimizer.enable_leaf_expression_pushdown",
            "false",
        )
        .build()
        .unwrap();
    assert!(
        !session
            .context()
            .copied_config()
            .options()
            .optimizer
            .enable_leaf_expression_pushdown,
        "an explicit datafusion.* conf must reach SessionConfig through the wrapper"
    );
}

/// C2-Q-001: swallow is the Unnest *path*, not whole-plan. A mixed plan (Filter
/// with no `Unnest` UNION ALL an `Unnest`) must still surface an inner-rule error
/// on the non-`Unnest` sibling — wrapping the full walk in `unwrap_or` reds this.
#[tokio::test]
async fn mixed_plan_non_unnest_inner_error_stays_loud() {
    const SQL: &str = "SELECT value FROM generate_series(1, 3) WHERE value > 0 \
         UNION ALL \
         SELECT unnest([1, 2])";
    let context = datafusion::prelude::SessionContext::new();
    let plan = context.sql(SQL).await.unwrap().into_unoptimized_plan();
    let display = plan.display_indent().to_string();
    assert!(
        display.contains("Filter") && display.contains("Unnest"),
        "fixture must mix a non-Unnest Filter with an Unnest: {display}"
    );

    let optimizer = Optimizer::with_rules(vec![wrap_leaf_rule_for_test(Arc::new(BoomOnFilter))]);
    let err = optimizer
        .optimize(plan, &OptimizerContext::new(), |_, _| {})
        .expect_err("non-Unnest Filter inner Err must stay loud on a mixed plan");
    assert!(
        err.to_string().contains("boom-on-filter"),
        "expected boom-on-filter, got {err}"
    );
}

#[tokio::test]
async fn a_left_join_projection_the_rule_cannot_rewrite_keeps_its_field_access() {
    const QUERY: &str = "SELECT get_field(s.st, 'A') AS a, get_field(s.st, 'B') AS b FROM \
         (SELECT s.*, t.x AS p FROM (SELECT 5 AS id, named_struct('A', 22, 'B', 'w') AS st) s \
         LEFT JOIN (SELECT 1 AS id, 7 AS x) t ON s.id = t.id) AS s WHERE p IS NULL";
    let stock = datafusion::prelude::SessionContext::new();
    let refusal = stock
        .sql(QUERY)
        .await
        .unwrap()
        .into_optimized_plan()
        .expect_err("the fixture must be a plan stock DataFusion 54.1 cannot optimize")
        .to_string();
    assert!(refusal.contains("__datafusion_extracted"), "{refusal}");
    let session = ReparkSession::new().unwrap();
    let batches = session.sql(QUERY).await.unwrap().collect().await.unwrap();
    let rendered = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    assert!(rendered.contains("| 22 | w |"), "{rendered}");
}

#[tokio::test]
async fn a_projection_inner_error_that_is_not_an_extraction_collision_stays_loud() {
    let context = datafusion::prelude::SessionContext::new();
    let plan = context
        .sql("SELECT value + 1 AS v FROM generate_series(1, 3)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    let display = plan.display_indent().to_string();
    assert!(
        display.contains("Projection") && !display.contains("Unnest"),
        "fixture must be a Projection with no Unnest: {display}"
    );
    let optimizer =
        Optimizer::with_rules(vec![wrap_leaf_rule_for_test(Arc::new(BoomOnProjection))]);
    let err = optimizer
        .optimize(plan, &OptimizerContext::new(), |_, _| {})
        .expect_err("a non-collision inner Err on a Projection must stay loud");
    assert!(
        err.to_string().contains("boom-on-projection"),
        "expected boom-on-projection, got {err}"
    );
}

#[derive(Debug)]
struct BoomOnFilter;

impl OptimizerRule for BoomOnFilter {
    fn name(&self) -> &'static str {
        "boom_on_filter"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> datafusion::common::Result<Transformed<LogicalPlan>> {
        if matches!(plan, LogicalPlan::Filter(_)) {
            return Err(DataFusionError::Internal("boom-on-filter".to_string()));
        }
        Ok(Transformed::no(plan))
    }
}

#[derive(Debug)]
struct BoomOnProjection;

impl OptimizerRule for BoomOnProjection {
    fn name(&self) -> &'static str {
        "boom_on_projection"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> datafusion::common::Result<Transformed<LogicalPlan>> {
        if matches!(plan, LogicalPlan::Projection(_)) {
            return Err(DataFusionError::Internal("boom-on-projection".to_string()));
        }
        Ok(Transformed::no(plan))
    }
}

fn optimized_text(frame: &datafusion::prelude::DataFrame) -> String {
    let plan = frame.clone().into_optimized_plan().unwrap();
    plan.display_indent().to_string()
}

async fn physical_text(frame: &datafusion::prelude::DataFrame) -> String {
    let plan = frame.clone().create_physical_plan().await.unwrap();
    datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string()
}

async fn row_count(frame: datafusion::prelude::DataFrame) -> usize {
    let batches = frame.collect().await.unwrap();
    batches
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum()
}

async fn session_with_ids(max_passes: Option<u8>) -> ReparkSession {
    let session = ReparkSession::new().unwrap();
    if let Some(passes) = max_passes {
        let set = format!("SET datafusion.optimizer.max_passes = {passes}");
        session.context().sql(&set).await.unwrap();
    }
    let ids: datafusion::arrow::array::ArrayRef =
        Arc::new(datafusion::arrow::array::Int64Array::from(vec![1, 2, 3]));
    let batch = datafusion::arrow::array::RecordBatch::try_from_iter([("id", ids)]).unwrap();
    session.context().register_batch("t", batch).unwrap();
    session
}

#[tokio::test]
async fn constant_only_group_keys_over_no_rows_answer_no_row() {
    for max_passes in [None, Some(1)] {
        let session = session_with_ids(max_passes).await;
        for query in [
            "SELECT count(*) FROM t WHERE id > 5 GROUP BY 'k'",
            "SELECT sum(id), max(id) FROM t WHERE id > 5 GROUP BY 'a', 1 + 1",
            "SELECT 'k', count(*) FROM t WHERE id > 5 GROUP BY 'k' HAVING 1 / count(*) = 1",
            "SELECT * FROM (SELECT 'k' AS k, count(*) AS c FROM t WHERE id > 5 GROUP BY 'k') \
             WHERE 1 / c = 1",
        ] {
            let frame = session.sql(query).await.unwrap();
            let plan = optimized_text(&frame);
            let key_less = plan.contains("groupBy=[[]]");
            assert_eq!(
                key_less,
                max_passes.is_none(),
                "{max_passes:?} {query}: {plan}"
            );
            assert_eq!(row_count(frame).await, 0, "{max_passes:?} {query}: {plan}");
        }
    }
}

#[tokio::test]
async fn a_column_key_beside_a_constant_keeps_the_datafusion_rewrite() {
    let session = ReparkSession::new().unwrap();
    let query = "SELECT count(*) FROM (VALUES (1), (2)) AS v(id) GROUP BY id, 'k'";
    let frame = session.sql(query).await.unwrap();
    let plan = optimized_text(&frame);
    assert!(plan.contains("groupBy=[[v.id]]"), "{plan}");
    assert!(!plan.contains("__repark_group_rows"), "{plan}");
    assert_eq!(row_count(frame).await, 2, "{plan}");
}

#[tokio::test]
async fn a_constant_key_count_reuses_its_count_and_answers_from_row_count_statistics() {
    let session = session_with_ids(None).await;
    let frame = session
        .sql("SELECT 'k', count(*) FROM t GROUP BY 1")
        .await
        .unwrap();
    let plan = optimized_text(&frame);
    assert!(
        plan.contains("Filter: count(Int64(1)) > Int64(0)"),
        "{plan}"
    );
    assert!(!plan.contains("__repark_group_rows"), "{plan}");
    let physical = physical_text(&frame).await;
    assert!(physical.contains("PlaceholderRowExec"), "{physical}");
    assert!(!physical.contains("AggregateExec"), "{physical}");
    assert_eq!(row_count(frame).await, 1, "{physical}");
}

#[tokio::test]
async fn a_constant_key_without_a_plain_count_adds_one_under_a_free_alias() {
    let session = session_with_ids(None).await;
    for (query, rows) in [
        ("SELECT 'k', sum(id) FROM t WHERE id > 5 GROUP BY 'k'", 0),
        (
            "SELECT 'k', count(NULL), count(1) FILTER (WHERE id > 5) FROM t GROUP BY 'k'",
            1,
        ),
        ("SELECT 'k', count(id) FROM t WHERE id > 5 GROUP BY 'k'", 0),
        (
            "SELECT 'k', sum(id) AS __repark_group_rows_1, max(id) AS __repark_group_rows_2 \
             FROM t GROUP BY 'k'",
            1,
        ),
    ] {
        let frame = session.sql(query).await.unwrap();
        let plan = optimized_text(&frame);
        let added = plan
            .matches("count(Int64(1)) AS __repark_group_rows_")
            .count();
        assert_eq!(added, 1, "{query}: {plan}");
        assert!(plan.contains("> Int64(0)"), "{query}: {plan}");
        assert_eq!(row_count(frame).await, rows, "{query}: {plan}");
    }
}

fn session_with_rows() -> ReparkSession {
    let session = ReparkSession::new().unwrap();
    let keys: datafusion::arrow::array::ArrayRef =
        Arc::new(datafusion::arrow::array::Int32Array::from(vec![1, 2, 3]));
    let names: datafusion::arrow::array::ArrayRef =
        Arc::new(datafusion::arrow::array::StringArray::from(vec![
            "a", "b", "c",
        ]));
    let batch =
        datafusion::arrow::array::RecordBatch::try_from_iter([("i", keys), ("s", names)]).unwrap();
    session.context().register_batch("t", batch).unwrap();
    session
}

async fn planned(session: &ReparkSession, sql: &str) -> String {
    optimized_text(&session.context().sql(sql).await.unwrap())
}

#[tokio::test]
async fn delete_and_update_plans_name_no_common_expression_column() {
    let session = session_with_rows();
    for sql in [
        "DELETE FROM t WHERE abs(i) > 1 AND abs(i) < 3",
        "DELETE FROM t WHERE CASE WHEN i = 1 THEN true END",
        "UPDATE t SET s = 'z' WHERE abs(i) > 1 AND abs(i) < 3",
        "UPDATE t SET s = CASE WHEN abs(i) > 1 AND abs(i) < 3 THEN 'z' ELSE s END",
    ] {
        let plan = planned(&session, sql).await;
        assert!(plan.starts_with("Dml: op=["), "{sql}: {plan}");
        assert!(!plan.contains("__common_expr"), "{sql}: {plan}");
    }
}

#[tokio::test]
async fn select_and_insert_plans_keep_common_expression_elimination() {
    let session = session_with_rows();
    for sql in [
        "SELECT i FROM t WHERE abs(i) > 1 AND abs(i) < 3",
        "SELECT CASE WHEN abs(i) > 1 AND abs(i) < 3 THEN 'z' ELSE s END FROM t",
        "INSERT INTO t SELECT i, CASE WHEN abs(i) > 1 AND abs(i) < 3 THEN 'z' ELSE s END FROM t",
    ] {
        let plan = planned(&session, sql).await;
        assert!(plan.contains("AS __common_expr_"), "{sql}: {plan}");
    }
}

fn session_with_struct_rows() -> ReparkSession {
    use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    let session = ReparkSession::new().unwrap();
    let field_a: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), None]));
    let st = StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Int32, true)),
        field_a,
    )]);
    let keys: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let names: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let batch = datafusion::arrow::array::RecordBatch::try_from_iter([
        ("i", keys),
        ("s", names),
        ("st", Arc::new(st) as ArrayRef),
    ])
    .unwrap();
    session.context().register_batch("t", batch).unwrap();
    session
}

#[tokio::test]
async fn delete_and_update_plans_keep_their_struct_field_reads() {
    let session = session_with_struct_rows();
    for sql in [
        "DELETE FROM t WHERE st['a'] BETWEEN 1 AND 2",
        "DELETE FROM t WHERE st['a'] IS NULL",
        "UPDATE t SET s = 'z' WHERE st['a'] IN (1, 3)",
        "UPDATE t SET s = 'z' WHERE CASE WHEN st['a'] > 1 THEN true END",
    ] {
        let plan = planned(&session, sql).await;
        assert!(plan.starts_with("Dml: op=["), "{sql}: {plan}");
        assert!(
            plan.contains("get_field(t.st, Utf8(\"a\"))"),
            "{sql}: {plan}"
        );
        assert!(!plan.contains("__datafusion_extracted"), "{sql}: {plan}");
    }
}

#[tokio::test]
async fn select_and_insert_plans_keep_struct_field_extraction() {
    let session = session_with_struct_rows();
    for sql in [
        "SELECT i FROM t WHERE st['a'] BETWEEN 1 AND 2",
        "INSERT INTO t SELECT i, s, st FROM t WHERE st['a'] IS NULL",
    ] {
        let plan = planned(&session, sql).await;
        assert!(plan.contains("AS __datafusion_extracted_"), "{sql}: {plan}");
    }
}

#[tokio::test]
async fn bitwise_xor_keeps_nulls_when_operands_repeat() {
    let session = ReparkSession::new().unwrap();
    let result = session
        .context()
        .sql(
            "SELECT k ^ k AS x, k ^ v ^ k AS y, k ^ 1 ^ k AS z
             FROM (VALUES (CAST(NULL AS BIGINT), 4), (3, NULL), (7, 5)) AS u(k, v)
             ORDER BY k NULLS FIRST",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    datafusion::assert_batches_eq!(
        [
            "+---+---+---+",
            "| x | y | z |",
            "+---+---+---+",
            "|   |   |   |",
            "| 0 |   | 1 |",
            "| 0 | 5 | 1 |",
            "+---+---+---+",
        ],
        &result
    );
}

const SPILL_ATTEMPTS: usize = 12;

const TRACE_EVENTS_SQL: &str = "CREATE TABLE trace_events AS SELECT v % 13 AS g, \
     CASE WHEN v % 29 = 0 THEN NULL ELSE md5(CAST(v % 337 AS VARCHAR)) END AS trace_id \
     FROM generate_series(1, 40000) AS t(v)";

const GROUPED_COUNT_DISTINCT_SQL: &str = "SELECT g, count(DISTINCT trace_id) AS n FROM \
     (SELECT g, arrow_cast(trace_id, 'Utf8View') AS trace_id FROM trace_events) GROUP BY g";

fn small_spilling_session() -> ReparkSession {
    ReparkSession::builder()
        .memory_limit_bytes(4 * 1024 * 1024)
        .target_partitions(2)
        .batch_size(64)
        .build()
        .expect("a 4 MiB pool builds")
}

fn repartition_spills(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut spills = 0;
    plan.apply(|node| {
        if node.name() == "RepartitionExec" {
            spills += node
                .metrics()
                .and_then(|metrics| metrics.spill_count())
                .unwrap_or(0);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan never fails");
    spills
}

#[tokio::test]
async fn bare_session_writes_one_spill_file_per_repartition_batch() {
    let session = ReparkSession::new().unwrap();
    let options = session.context().copied_config().options().clone();
    assert_eq!(options.execution.max_spill_file_size_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_grouped_count_distinct_spilling_from_two_repartition_inputs_never_hangs() {
    let mut attempts_that_spilled = 0;
    for attempt in 1..=SPILL_ATTEMPTS {
        let session = small_spilling_session();
        let context = session.context();
        context
            .sql(TRACE_EVENTS_SQL)
            .await
            .expect("the table plans")
            .collect()
            .await
            .expect("the table fills");
        let plan = context
            .sql(GROUPED_COUNT_DISTINCT_SQL)
            .await
            .expect("the aggregate plans")
            .create_physical_plan()
            .await
            .expect("the physical plan builds");
        let running = collect(Arc::clone(&plan), context.task_ctx());
        let Ok(outcome) = tokio::time::timeout(Duration::from_secs(20), running).await else {
            panic!(
                "attempt {attempt}: a grouped count distinct that spills made no progress for 20 s"
            );
        };
        match outcome {
            Ok(batches) => {
                let rows: usize = batches
                    .iter()
                    .map(arrow::array::RecordBatch::num_rows)
                    .sum();
                assert_eq!(rows, 13, "attempt {attempt}: one row per group");
            }
            Err(error) => assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "attempt {attempt}: only the typed pool refusal may end the query, got: {error}"
            ),
        }
        if repartition_spills(&plan) > 0 {
            attempts_that_spilled += 1;
        }
    }
    assert!(
        attempts_that_spilled > 0,
        "no attempt spilled in a repartition, so the pin no longer reaches the spill pool"
    );
}

const JOIN_FILTER_UMBRELLA_KEY: &str = "datafusion.optimizer.enable_dynamic_filter_pushdown";
const JOIN_FILTER_KEY: &str = "datafusion.optimizer.enable_join_dynamic_filter_pushdown";
const JOIN_FILTER_BIG_KEYS: [Option<i64>; 8] =
    [Some(1), Some(2), Some(3), Some(4), None, None, None, None];
const JOIN_FILTER_SMALL_KEYS: [Option<i64>; 3] = [Some(1), None, None];
const JOIN_FILTER_CELLS: [(&str, &[&str]); 6] = [
    (
        "SELECT count(*) FROM (SELECT k FROM big INTERSECT SELECT k FROM small) x",
        &["2"],
    ),
    (
        "SELECT count(*) FROM (SELECT k FROM small EXCEPT SELECT k FROM big) x",
        &["0"],
    ),
    (
        "SELECT count(*) FROM big a JOIN small b ON a.k IS NOT DISTINCT FROM b.k",
        &["9"],
    ),
    (
        "SELECT count(*) FROM big a \
         WHERE EXISTS (SELECT 1 FROM small b WHERE a.k IS NOT DISTINCT FROM b.k)",
        &["5"],
    ),
    (
        "SELECT count(*) FROM small b \
         WHERE NOT EXISTS (SELECT 1 FROM big a WHERE a.k IS NOT DISTINCT FROM b.k)",
        &["0"],
    ),
    (
        "SELECT count(*), count(a.id) FROM small b \
         LEFT JOIN big a ON a.k IS NOT DISTINCT FROM b.k",
        &["9", "9"],
    ),
];

fn write_join_filter_keys(dir: &Path, keys: &[Option<i64>]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("k", DataType::Int64, true),
    ]));
    let ids: Vec<i64> = (1..).take(keys.len()).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(keys.to_vec())),
        ],
    )
    .expect("the id and k batch is well formed");
    std::fs::create_dir_all(dir).expect("create the folder");
    let file = std::fs::File::create(dir.join("part-0.parquet")).expect("create the parquet file");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(4))
        .build();
    let mut writer =
        ArrowWriter::try_new(file, schema, Some(properties)).expect("open the parquet writer");
    writer.write(&batch).expect("write the batch");
    writer.close().expect("close the parquet writer");
}

async fn join_filter_session(dir: &Path) -> ReparkSession {
    let session = ReparkSession::new().expect("a session");
    for name in ["big", "small"] {
        let frame = session
            .read_parquet(dir.join(name).to_str().expect("a utf-8 path"))
            .await
            .expect("read the folder");
        session
            .context()
            .register_table(name, frame.into_view())
            .expect("register the view");
    }
    session
}

async fn join_filter_first_row(session: &ReparkSession, query: &str) -> Vec<String> {
    let batches = session
        .sql(query)
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("run the query");
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .expect("one row");
    batch
        .columns()
        .iter()
        .map(|column| {
            arrow::util::display::array_value_to_string(column, 0).expect("display the value")
        })
        .collect()
}

fn join_filter_on(session: &ReparkSession) -> bool {
    session
        .context()
        .state()
        .config()
        .options()
        .optimizer
        .enable_join_dynamic_filter_pushdown
}

#[tokio::test]
async fn a_join_that_matches_null_keeps_the_rows_of_an_all_null_row_group() {
    let dir = tempfile::tempdir().expect("a temp dir");
    write_join_filter_keys(&dir.path().join("big"), &JOIN_FILTER_BIG_KEYS);
    write_join_filter_keys(&dir.path().join("small"), &JOIN_FILTER_SMALL_KEYS);
    let session = join_filter_session(dir.path()).await;
    assert!(!join_filter_on(&session));
    for _ in 0..5 {
        for (query, expected) in JOIN_FILTER_CELLS {
            assert_eq!(
                join_filter_first_row(&session, query).await,
                expected,
                "{query}"
            );
        }
    }
}

#[tokio::test]
async fn only_its_own_key_turns_the_join_dynamic_filter_on() {
    let session = ReparkSession::new().expect("a session");
    assert!(!join_filter_on(&session));
    for statement in [
        format!("SET {JOIN_FILTER_UMBRELLA_KEY} = true"),
        format!("SET {JOIN_FILTER_UMBRELLA_KEY} = 'true'"),
    ] {
        let message = match session.sql(&statement).await {
            Ok(_) => panic!("{statement} was accepted"),
            Err(error) => error.to_string(),
        };
        assert!(message.contains(JOIN_FILTER_KEY), "{statement}: {message}");
        assert!(!join_filter_on(&session), "{statement}");
    }
    assert!(
        ReparkSession::builder()
            .config(JOIN_FILTER_UMBRELLA_KEY, "true")
            .build()
            .is_err()
    );
    session
        .sql(&format!("SET {JOIN_FILTER_KEY} = true"))
        .await
        .expect("the specific key opts in");
    assert!(join_filter_on(&session));
    let opted = ReparkSession::builder()
        .config(JOIN_FILTER_KEY, "true")
        .build()
        .expect("the specific key opts in at build");
    assert!(join_filter_on(&opted));
}

const WINDOW_LIMIT_KEY: &str = "datafusion.optimizer.enable_window_limits";
const WINDOW_LIMIT_FRAMES: [(&str, i64, i64); 4] = [
    (
        "sum(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        2,
        0,
    ),
    (
        "sum(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING)",
        0,
        2,
    ),
    (
        "sum(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
        1,
        1,
    ),
    (
        "sum(id) OVER (PARTITION BY k ORDER BY id ROWS UNBOUNDED PRECEDING)",
        i64::MAX,
        0,
    ),
];

fn write_window_limit_file(path: &Path, ids: Vec<i64>, keys: Vec<i64>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(keys)),
        ],
    )
    .expect("the id and k batch is well formed");
    let file = std::fs::File::create(path).expect("create the parquet file");
    let mut writer = ArrowWriter::try_new(file, schema, None).expect("open the parquet writer");
    writer.write(&batch).expect("write the batch");
    writer.close().expect("close the parquet writer");
}

async fn window_limit_session(dir: &Path) -> ReparkSession {
    let folder = dir.join("w");
    std::fs::create_dir_all(&folder).expect("create the folder");
    let even: Vec<i64> = (0..400).step_by(2).collect();
    let even_keys = vec![5; even.len()];
    write_window_limit_file(&folder.join("part-0.parquet"), even, even_keys);
    let mut ids: Vec<i64> = (1..400).step_by(2).collect();
    let mut keys = vec![5; ids.len()];
    ids.extend(1000..1200);
    keys.resize(ids.len(), 1);
    write_window_limit_file(&folder.join("part-1.parquet"), ids, keys);
    let session = ReparkSession::new().expect("a session");
    let frame = session
        .read_parquet(folder.to_str().expect("a utf-8 path"))
        .await
        .expect("read the folder");
    session
        .context()
        .register_table("w", frame.into_view())
        .expect("register the view");
    session
}

fn window_limit_expected(id: i64, before: i64, after: i64) -> i64 {
    let (first, last) = if id >= 1000 { (1000, 1199) } else { (0, 399) };
    ((id - before).max(first)..=(id + after).min(last)).sum()
}

async fn window_limit_cells(session: &ReparkSession, query: &str) -> Vec<Vec<String>> {
    let batches = session
        .sql(query)
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("run the query");
    let mut rows: Vec<Vec<String>> = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        arrow::util::display::array_value_to_string(column, row)
                            .expect("display the value")
                    })
                    .collect(),
            );
        }
    }
    rows
}

async fn window_limit_fetch_below_window(session: &ReparkSession, query: &str) -> bool {
    let rows = window_limit_cells(session, &format!("EXPLAIN {query}")).await;
    let text = rows
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join(" ");
    assert!(text.contains("WindowAggExec"), "{text}");
    let below = text
        .rsplit("WindowAggExec")
        .next()
        .expect("a split yields one part at least");
    below.contains("fetch=") || below.contains("TopK")
}

fn window_limit_on(session: &ReparkSession) -> bool {
    session
        .context()
        .state()
        .config()
        .options()
        .optimizer
        .enable_window_limits
}

#[tokio::test]
async fn a_limit_above_a_partitioned_window_keeps_each_row_its_whole_frame() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let session = window_limit_session(dir.path()).await;
    assert!(!window_limit_on(&session));
    for (window, before, after) in WINDOW_LIMIT_FRAMES {
        let query = format!("SELECT id, {window} AS s FROM w");
        let all = window_limit_cells(&session, &query).await;
        assert_eq!(all.len(), 600, "{query}");
        let limited = format!("{query} LIMIT 9");
        assert!(
            !window_limit_fetch_below_window(&session, &limited).await,
            "{limited}"
        );
        let mut answers = vec![all];
        for _ in 0..10 {
            let rows = window_limit_cells(&session, &limited).await;
            assert_eq!(rows.len(), 9, "{limited}");
            answers.push(rows);
        }
        for row in answers.iter().flatten() {
            let id: i64 = row[0].parse().expect("an id");
            let expected = window_limit_expected(id, before, after).to_string();
            assert_eq!(row[1], expected, "{limited}: id {id}");
        }
    }
    session
        .sql(&format!("SET {WINDOW_LIMIT_KEY} = true"))
        .await
        .expect("the key opts in");
    let (window, _, _) = WINDOW_LIMIT_FRAMES[0];
    let limited = format!("SELECT id, {window} AS s FROM w LIMIT 9");
    assert!(
        window_limit_fetch_below_window(&session, &limited).await,
        "{limited}"
    );
}

#[tokio::test]
async fn only_its_own_key_turns_the_window_limit_on() {
    let session = ReparkSession::new().expect("a session");
    assert!(!window_limit_on(&session));
    session
        .sql(&format!("SET {WINDOW_LIMIT_KEY} = true"))
        .await
        .expect("the key opts in");
    assert!(window_limit_on(&session));
    let opted = ReparkSession::builder()
        .config(WINDOW_LIMIT_KEY, "true")
        .build()
        .expect("the key opts in at build");
    assert!(window_limit_on(&opted));
}
