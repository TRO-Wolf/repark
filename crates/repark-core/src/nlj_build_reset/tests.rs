use arrow::array::Int32Array;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::logical_expr::JoinType;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use futures::StreamExt;

use super::*;

async fn drain_rows(stream: SendableRecordBatchStream) -> usize {
    let mut stream = stream;
    let mut total = 0;
    while let Some(batch) = stream.next().await {
        total += batch.expect("a drained stream yields no error").num_rows();
    }
    total
}

fn empty_input() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    Arc::new(EmptyExec::new(schema))
}

fn two_partition_input() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    datafusion::physical_plan::test::TestMemoryExec::try_new_exec(
        &[vec![int_batch()], vec![int_batch()]],
        schema,
        None,
    )
    .expect("a two-partition memory input builds")
}

fn repartitioned(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(2))
            .expect("a repartition over an empty input builds"),
    )
}

fn tiny_join() -> Arc<dyn ExecutionPlan> {
    Arc::new(
        NestedLoopJoinExec::try_new(empty_input(), empty_input(), None, &JoinType::Inner, None)
            .expect("a filter-free inner nested-loop join builds"),
    )
}

fn int_batch() -> arrow::array::RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    arrow::array::RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)])) as _],
    )
    .expect("a two-row batch builds")
}

#[tokio::test]
async fn a_bare_repartition_exec_runs_only_once() {
    let plan = repartitioned(two_partition_input());
    let context = Arc::new(TaskContext::default());
    let first = plan
        .execute(0, Arc::clone(&context))
        .expect("the first execute succeeds");
    drain_rows(first).await;
    let mut second = plan
        .execute(0, Arc::clone(&context))
        .expect("the second stream builds lazy");
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let waker = futures::task::noop_waker();
        let mut polling = std::task::Context::from_waker(&waker);
        let _ = second.as_mut().poll_next(&mut polling);
    }));
    let Err(payload) = panicked else {
        panic!("a twice-executed RepartitionExec must not poll clean");
    };
    let text = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&'static str>()
                .map(ToString::to_string)
        })
        .unwrap_or_default();
    assert!(
        text.contains("partition not used yet"),
        "the second poll is the upstream one-shot failure, got: {text}"
    );
}

#[tokio::test]
async fn the_wrapper_runs_a_one_shot_child_twice() {
    let plan = Arc::new(NljBuildSideExec::new(
        repartitioned(empty_input()),
        BuildSidePolicy::Spill,
    ));
    let context = Arc::new(TaskContext::default());
    for _ in 0..2 {
        let stream = plan
            .execute(0, Arc::clone(&context))
            .expect("every execute gets fresh state");
        drain_rows(stream).await;
    }
}

#[test]
fn the_rule_wraps_only_the_build_side_of_a_nested_loop_join() {
    let rule = NljBuildSideReset;
    let config = ConfigOptions::new();
    let rewritten = rule
        .optimize(tiny_join(), &config)
        .expect("the rule applies");
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join node survives the rule");
    let wrapped = join.children()[0]
        .downcast_ref::<NljBuildSideExec>()
        .expect("the left (build) child is wrapped");
    assert_eq!(
        wrapped.policy(),
        BuildSidePolicy::Spill,
        "an inner join with one right partition spills"
    );
    assert!(
        join.children()[1]
            .downcast_ref::<NljBuildSideExec>()
            .is_none(),
        "the right (probe) child is untouched"
    );
    assert_eq!(
        rewritten.schema().fields().len(),
        tiny_join().schema().fields().len(),
        "the rewrite keeps the schema"
    );
}

#[test]
fn the_rule_leaves_plans_without_a_nested_loop_join_alone() {
    let rule = NljBuildSideReset;
    let config = ConfigOptions::new();
    let bare = empty_input();
    let rewritten = rule
        .optimize(Arc::clone(&bare), &config)
        .expect("the rule applies");
    assert!(
        Arc::ptr_eq(&rewritten, &bare),
        "a plan with no nested-loop join keeps its identity"
    );
}

#[test]
fn the_rule_is_idempotent() {
    let rule = NljBuildSideReset;
    let config = ConfigOptions::new();
    let once = rule
        .optimize(tiny_join(), &config)
        .expect("the first rewrite applies");
    let twice = rule
        .optimize(Arc::clone(&once), &config)
        .expect("the rule reapplies");
    assert!(
        Arc::ptr_eq(&once, &twice),
        "a wrapped build side is not wrapped again"
    );
}

#[test]
fn the_wrapper_delegates_properties_and_limit_pushdown() {
    let inner = repartitioned(empty_input());
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(NljBuildSideExec::new(
        Arc::clone(&inner),
        BuildSidePolicy::Spill,
    ));
    assert_eq!(
        wrapped.schema(),
        inner.schema(),
        "the wrapper keeps the schema"
    );
    assert_eq!(
        wrapped.output_partitioning(),
        inner.output_partitioning(),
        "the wrapper keeps the partitioning"
    );
    assert_eq!(
        wrapped.fetch(),
        inner.fetch(),
        "the wrapper keeps the fetch"
    );
    assert_eq!(
        wrapped.supports_limit_pushdown(),
        inner.supports_limit_pushdown(),
        "the wrapper keeps limit-pushdown support"
    );
    assert_eq!(wrapped.children().len(), 1, "the wrapper is unary");
    Arc::new(NljBuildSideExec::new(
        Arc::clone(&inner),
        BuildSidePolicy::Spill,
    ))
    .with_new_children(vec![])
    .expect_err("a child count other than one refuses");
}

fn join_with(join_type: JoinType, right_partitions: usize) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    let empty: Vec<Vec<arrow::array::RecordBatch>> = vec![Vec::new(); right_partitions];
    let right = datafusion::physical_plan::test::TestMemoryExec::try_new_exec(&empty, schema, None)
        .expect("a multi-partition memory right side builds");
    Arc::new(
        NestedLoopJoinExec::try_new(empty_input(), right, None, &join_type, None)
            .expect("a filter-free nested-loop join builds"),
    )
}

fn wrapped_policy(plan: Arc<dyn ExecutionPlan>) -> BuildSidePolicy {
    let rule = NljBuildSideReset;
    let rewritten = rule
        .optimize(plan, &ConfigOptions::new())
        .expect("the rule applies");
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join node survives the rule");
    join.children()[0]
        .downcast_ref::<NljBuildSideExec>()
        .expect("the build child is wrapped")
        .policy()
}

#[test]
fn the_rule_refuses_only_the_left_family_past_one_right_partition() {
    use BuildSidePolicy::{RefuseFallback, Spill};
    let cases = [
        (JoinType::Inner, 1, Spill),
        (JoinType::Inner, 4, Spill),
        (JoinType::Left, 1, Spill),
        (JoinType::Left, 4, RefuseFallback),
        (JoinType::LeftSemi, 1, Spill),
        (JoinType::LeftSemi, 4, RefuseFallback),
        (JoinType::LeftAnti, 1, Spill),
        (JoinType::LeftAnti, 4, RefuseFallback),
        (JoinType::LeftMark, 1, Spill),
        (JoinType::LeftMark, 4, RefuseFallback),
        (JoinType::Right, 4, Spill),
        (JoinType::RightSemi, 4, Spill),
        (JoinType::RightAnti, 4, Spill),
        (JoinType::RightMark, 4, Spill),
        (JoinType::Full, 1, Spill),
        (JoinType::Full, 4, Spill),
    ];
    for (join_type, right_partitions, expected) in cases {
        assert_eq!(
            wrapped_policy(join_with(join_type, right_partitions)),
            expected,
            "the policy must split exactly on the documented set"
        );
    }
}

fn refusing_context() -> Arc<TaskContext> {
    use datafusion::execution::memory_pool::{FairSpillPool, MemoryConsumer, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    use crate::pool_refusals::{PoolRefusalLog, RefusalRecordingPool};
    let log = Arc::new(PoolRefusalLog::default());
    let pool: Arc<dyn MemoryPool> = Arc::new(RefusalRecordingPool::new(
        Arc::new(FairSpillPool::new(64 * 1024 * 1024)),
        Arc::clone(&log),
    ));
    MemoryConsumer::new("probe")
        .register(&pool)
        .try_grow(1024 * 1024 * 1024)
        .expect_err("one gigabyte does not fit sixty-four megabytes");
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .build_arc()
        .expect("a test runtime builds");
    Arc::new(TaskContext::default().with_runtime(runtime))
}

#[tokio::test]
async fn the_second_execute_refuses_typed_when_the_fallback_is_unsafe() {
    let plan = Arc::new(NljBuildSideExec::new(
        repartitioned(two_partition_input()),
        BuildSidePolicy::RefuseFallback,
    ));
    let context = refusing_context();
    let first = plan
        .execute(0, Arc::clone(&context))
        .expect("the load execute succeeds");
    drain_rows(first).await;
    let Err(error) = plan.execute(0, Arc::clone(&context)) else {
        panic!("the fallback execute must not produce rows")
    };
    let message = error.to_string();
    assert!(
        message.to_lowercase().contains("resources exhausted") && message.contains("fair("),
        "the refusal is the genuine pool text, got: {message}"
    );
    assert!(
        message.contains("the bounded memory pool refused this plan"),
        "the refusal carries the containment disclosure, got: {message}"
    );
}

#[tokio::test]
async fn the_second_execute_spills_when_no_refusal_was_recorded() {
    let plan = Arc::new(NljBuildSideExec::new(
        repartitioned(two_partition_input()),
        BuildSidePolicy::RefuseFallback,
    ));
    let context = Arc::new(TaskContext::default());
    for _ in 0..2 {
        let stream = plan
            .execute(0, Arc::clone(&context))
            .expect("no recorded refusal means nothing to refuse with");
        drain_rows(stream).await;
    }
}

#[tokio::test]
async fn the_wrapper_replays_values_on_every_execute() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    let single = Arc::new(
        RepartitionExec::try_new(
            datafusion::physical_plan::test::TestMemoryExec::try_new_exec(
                &[vec![int_batch()]],
                Arc::clone(&schema),
                None,
            )
            .expect("a one-batch memory input builds"),
            Partitioning::RoundRobinBatch(1),
        )
        .expect("a repartition over memory builds"),
    );
    let wrapped = NljBuildSideExec::new(single, BuildSidePolicy::Spill);
    let context = Arc::new(TaskContext::default());
    for _ in 0..2 {
        let stream = wrapped
            .execute(0, Arc::clone(&context))
            .expect("every execute succeeds");
        assert_eq!(
            drain_rows(stream).await,
            2,
            "every execute replays the rows"
        );
    }
}

#[test]
fn the_wrapper_states_one_partition_and_keeps_its_order() {
    let wrapped = NljBuildSideExec::new(empty_input(), BuildSidePolicy::Spill);
    assert!(matches!(
        wrapped.required_input_distribution().as_slice(),
        [Distribution::SinglePartition]
    ));
    assert_eq!(wrapped.benefits_from_input_partitioning(), vec![false]);
    assert_eq!(wrapped.maintains_input_order(), vec![true]);
}

fn projected(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let column: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(datafusion::physical_expr::expressions::Column::new("id", 0));
    Arc::new(
        ProjectionExec::try_new(
            vec![datafusion::physical_plan::projection::ProjectionExpr {
                expr: column,
                alias: "id".to_string(),
            }],
            input,
        )
        .expect("a projection of the one column builds"),
    )
}

fn join_over(left: Arc<dyn ExecutionPlan>, join_type: JoinType) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        NestedLoopJoinExec::try_new(left, empty_input(), None, &join_type, None)
            .expect("a filter-free nested-loop join builds"),
    )
}

#[test]
fn the_rule_recognises_a_reset_build_side_under_a_projection() {
    let reset = Arc::new(NljBuildSideExec::new(empty_input(), BuildSidePolicy::Spill));
    let plan = join_over(projected(reset), JoinType::Inner);
    let rewritten = NljBuildSideReset
        .optimize(Arc::clone(&plan), &ConfigOptions::new())
        .expect("the rule applies");
    assert!(
        Arc::ptr_eq(&rewritten, &plan),
        "a build side already reset below a projection is not wrapped again"
    );
}

#[test]
fn the_rule_refreshes_a_policy_the_join_no_longer_asks_for() {
    let stale = Arc::new(NljBuildSideExec::new(empty_input(), BuildSidePolicy::Spill));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    let empty: Vec<Vec<arrow::array::RecordBatch>> = vec![Vec::new(); 4];
    let right = datafusion::physical_plan::test::TestMemoryExec::try_new_exec(&empty, schema, None)
        .expect("a four-partition right side builds");
    let plan: Arc<dyn ExecutionPlan> = Arc::new(
        NestedLoopJoinExec::try_new(projected(stale), right, None, &JoinType::Left, None)
            .expect("a left nested-loop join builds"),
    );
    let rewritten = NljBuildSideReset
        .optimize(plan, &ConfigOptions::new())
        .expect("the rule applies");
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join survives the rule");
    let projection = join.children()[0]
        .downcast_ref::<ProjectionExec>()
        .expect("the projection above the wrapper stays");
    let wrapper = projection
        .input()
        .downcast_ref::<NljBuildSideExec>()
        .expect("the wrapper stays one wrapper");
    assert_eq!(wrapper.policy(), BuildSidePolicy::RefuseFallback);
    assert!(
        wrapper.inner.downcast_ref::<NljBuildSideExec>().is_none(),
        "the refreshed wrapper wraps no wrapper"
    );
}

fn four_partitions() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    datafusion::physical_plan::test::TestMemoryExec::try_new_exec(
        &[
            vec![int_batch()],
            vec![int_batch()],
            vec![int_batch()],
            vec![int_batch()],
        ],
        schema,
        None,
    )
    .expect("a four-partition memory input builds")
}

fn kept_probe(policy: BuildSidePolicy) -> Arc<dyn ExecutionPlan> {
    Arc::new(NljBuildSideExec::new(
        Arc::new(CoalescePartitionsExec::new(four_partitions())),
        policy,
    ))
}

fn swapped(join_type: JoinType, probe: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        NestedLoopJoinExec::try_new(empty_input(), probe, None, &join_type, None)
            .expect("a filter-free nested-loop join builds"),
    )
}

fn reset(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    NljBuildSideReset
        .optimize(plan, &ConfigOptions::new())
        .expect("the rule applies")
}

fn count_named(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    let mut found = 0;
    plan.apply(|node| {
        if node.name() == name {
            found += 1;
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
    .expect("the walk succeeds");
    found
}

#[test]
fn the_rule_takes_a_wrapper_and_its_coalesce_off_a_probe_side() {
    let rewritten = reset(swapped(JoinType::Left, kept_probe(BuildSidePolicy::Spill)));
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join stays at the root");
    assert!(
        join.right().downcast_ref::<NljBuildSideExec>().is_none(),
        "no wrapper is left on the probe side"
    );
    assert!(
        join.right()
            .downcast_ref::<CoalescePartitionsExec>()
            .is_none(),
        "the coalesce the wrapper kept goes with it"
    );
    assert_eq!(join.right().output_partitioning().partition_count(), 4);
    let build = join
        .left()
        .downcast_ref::<NljBuildSideExec>()
        .expect("the build side is wrapped");
    assert_eq!(
        build.policy(),
        BuildSidePolicy::RefuseFallback,
        "the policy follows the probe side as it now is: a left join over four partitions"
    );
    assert_eq!(count_named(&rewritten, "NljBuildSideExec"), 1);
    assert_eq!(rewritten.output_partitioning().partition_count(), 4);
}

#[test]
fn the_rule_takes_a_wrapper_off_a_probe_side_under_a_projection_and_a_cooperative_wrapper() {
    let probe = projected(Arc::new(CooperativeExec::new(kept_probe(
        BuildSidePolicy::Spill,
    ))));
    let rewritten = reset(swapped(JoinType::Inner, probe));
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join stays at the root");
    let projection = join
        .right()
        .downcast_ref::<ProjectionExec>()
        .expect("the projection on the probe side stays");
    let cooperative = projection
        .input()
        .downcast_ref::<CooperativeExec>()
        .expect("the cooperative wrapper stays");
    assert!(
        cooperative.input().children().is_empty(),
        "the cooperative wrapper now reads the scan itself"
    );
    assert_eq!(join.right().output_partitioning().partition_count(), 4);
    assert_eq!(count_named(&rewritten, "NljBuildSideExec"), 1);
}

#[test]
fn guard_the_rule_recognises_a_reset_build_side_under_a_cooperative_wrapper() {
    let reset_side = Arc::new(NljBuildSideExec::new(empty_input(), BuildSidePolicy::Spill));
    let plan = join_over(Arc::new(CooperativeExec::new(reset_side)), JoinType::Inner);
    let rewritten = reset(Arc::clone(&plan));
    assert!(
        Arc::ptr_eq(&rewritten, &plan),
        "a build side already reset below a cooperative wrapper is not wrapped again"
    );
}

#[test]
fn the_rule_merges_the_join_for_a_parent_that_needs_one_partition() {
    let join = swapped(JoinType::Inner, kept_probe(BuildSidePolicy::Spill));
    assert_eq!(join.output_partitioning().partition_count(), 1);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(
        datafusion::physical_plan::limit::GlobalLimitExec::new(join, 0, Some(3)),
    );
    let rewritten = reset(plan);
    let limit = rewritten
        .downcast_ref::<datafusion::physical_plan::limit::GlobalLimitExec>()
        .expect("the limit stays at the root");
    let merge = limit
        .input()
        .downcast_ref::<CoalescePartitionsExec>()
        .expect("a coalesce gives the limit its one partition back");
    assert!(merge.input().is::<NestedLoopJoinExec>());
    assert_eq!(merge.input().output_partitioning().partition_count(), 4);
}

#[test]
fn the_rule_merges_in_order_for_a_parent_that_needs_one_ordered_partition() {
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_expr_common::sort_expr::{LexRequirement, PhysicalSortRequirement};
    use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    let join = swapped(JoinType::Inner, kept_probe(BuildSidePolicy::Spill));
    let key = datafusion::physical_plan::expressions::col("id", join.schema().as_ref())
        .expect("the join outputs id");
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::clone(&key))])
        .expect("an ordering of one key");
    let sorted: Arc<dyn ExecutionPlan> =
        Arc::new(SortExec::new(ordering, join).with_preserve_partitioning(true));
    let required = LexRequirement::new(vec![PhysicalSortRequirement::new(key, None)])
        .expect("a requirement of one key");
    let plan: Arc<dyn ExecutionPlan> = Arc::new(OutputRequirementExec::new(
        sorted,
        Some(OrderingRequirements::new(required)),
        Distribution::SinglePartition,
        None,
    ));
    let rewritten = reset(plan);
    let merge = rewritten.children()[0]
        .downcast_ref::<SortPreservingMergeExec>()
        .expect("a sort-preserving merge gives the parent one partition in its order");
    assert!(merge.input().is::<SortExec>());
    assert_eq!(merge.input().output_partitioning().partition_count(), 4);
}

#[test]
fn the_rule_leaves_its_own_output_after_a_swap_alone() {
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(datafusion::physical_plan::limit::GlobalLimitExec::new(
            swapped(JoinType::Right, kept_probe(BuildSidePolicy::RefuseFallback)),
            0,
            Some(3),
        ));
    let once = reset(plan);
    let twice = reset(Arc::clone(&once));
    assert!(
        Arc::ptr_eq(&once, &twice),
        "the rule's own output is left alone"
    );
    assert_eq!(count_named(&once, "NljBuildSideExec"), 1);
    assert_eq!(count_named(&once, "CoalescePartitionsExec"), 1);
}

fn fanned(width: usize, probe: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        RepartitionExec::try_new(probe, Partitioning::RoundRobinBatch(width))
            .expect("a round-robin repartition builds"),
    )
}

#[test]
fn the_rule_drops_a_round_robin_over_a_probe_wrapper_once_the_probe_has_its_partitions() {
    let probe = fanned(4, kept_probe(BuildSidePolicy::Spill));
    let rewritten = reset(swapped(JoinType::Left, probe));
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join stays at the root");
    assert!(
        join.right().children().is_empty(),
        "the probe side is the scan itself: no round-robin, wrapper or coalesce over it"
    );
    assert_eq!(join.right().output_partitioning().partition_count(), 4);
    assert_eq!(count_named(&rewritten, "RepartitionExec"), 0);
    assert_eq!(count_named(&rewritten, "NljBuildSideExec"), 1);
    assert!(Arc::ptr_eq(&reset(Arc::clone(&rewritten)), &rewritten));
}

#[test]
fn the_rule_keeps_a_round_robin_over_a_probe_wrapper_that_still_widens_the_probe_side() {
    let probe = projected(fanned(8, kept_probe(BuildSidePolicy::Spill)));
    let rewritten = reset(swapped(JoinType::Inner, probe));
    let join = rewritten
        .downcast_ref::<NestedLoopJoinExec>()
        .expect("the join stays at the root");
    let projection = join
        .right()
        .downcast_ref::<ProjectionExec>()
        .expect("the projection on the probe side stays");
    let repartition = projection
        .input()
        .downcast_ref::<RepartitionExec>()
        .expect("the round-robin stays where it still widens");
    assert_eq!(
        repartition.input().output_partitioning().partition_count(),
        4
    );
    assert!(repartition.input().children().is_empty());
    assert_eq!(join.right().output_partitioning().partition_count(), 8);
    assert_eq!(count_named(&rewritten, "NljBuildSideExec"), 1);
    assert!(Arc::ptr_eq(&reset(Arc::clone(&rewritten)), &rewritten));
}

#[test]
fn the_rule_takes_off_a_round_robin_above_the_join_once_the_join_has_its_partitions() {
    let plan = fanned(
        4,
        swapped(JoinType::Inner, kept_probe(BuildSidePolicy::Spill)),
    );
    let rewritten = reset(plan);
    assert!(
        rewritten.is::<NestedLoopJoinExec>(),
        "the join itself now gives the four partitions the round-robin made"
    );
    assert_eq!(rewritten.output_partitioning().partition_count(), 4);
    assert_eq!(count_named(&rewritten, "RepartitionExec"), 0);
    assert!(Arc::ptr_eq(&reset(Arc::clone(&rewritten)), &rewritten));
}
