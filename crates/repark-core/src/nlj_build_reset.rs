use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRewriter};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr_common::sort_expr::OrderingRequirements;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{PlanProperties, reset_plan_states};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, SendableRecordBatchStream,
};

use crate::pool_refusals::{REFUSAL_CONTAINMENT_NOTE, pool_refusal_log};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BuildSidePolicy {
    Spill,
    RefuseFallback,
}

impl BuildSidePolicy {
    pub(crate) fn for_join(join_type: JoinType, right_partitions: usize) -> Self {
        let left_family = matches!(
            join_type,
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
        );
        let final_right_pass = matches!(
            join_type,
            JoinType::Right
                | JoinType::Full
                | JoinType::RightSemi
                | JoinType::RightAnti
                | JoinType::RightMark
        );
        if final_right_pass || (left_family && right_partitions > 1) {
            Self::RefuseFallback
        } else {
            Self::Spill
        }
    }
}

#[derive(Debug)]
pub(crate) struct NljBuildSideExec {
    inner: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    policy: BuildSidePolicy,
    executes: AtomicUsize,
}

impl NljBuildSideExec {
    fn new(inner: Arc<dyn ExecutionPlan>, policy: BuildSidePolicy) -> Self {
        let source = inner.properties();
        let properties = PlanProperties::new(
            source.equivalence_properties().clone(),
            source.output_partitioning().clone(),
            source.emission_type,
            source.boundedness,
        )
        .with_evaluation_type(source.evaluation_type)
        .with_scheduling_type(source.scheduling_type);
        Self {
            inner,
            properties: Arc::new(properties),
            policy,
            executes: AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn policy(&self) -> BuildSidePolicy {
        self.policy
    }

    fn fallback_refusal(context: &TaskContext) -> Option<DataFusionError> {
        let recorded = pool_refusal_log(context.memory_pool().as_ref())?.last_refusal()?;
        Some(DataFusionError::ResourcesExhausted(format!(
            "{recorded}\n{REFUSAL_CONTAINMENT_NOTE}"
        )))
    }
}

impl std::fmt::Display for NljBuildSideExec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "NljBuildSideExec")
    }
}

impl DisplayAs for NljBuildSideExec {
    fn fmt_as(
        &self,
        _mode: DisplayFormatType,
        formatter: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(formatter, "NljBuildSideExec")
    }
}

#[allow(clippy::missing_errors_doc)]
impl ExecutionPlan for NljBuildSideExec {
    fn name(&self) -> &'static str {
        "NljBuildSideExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let [child] = children.try_into().map_err(|children: Vec<_>| {
            DataFusionError::Internal(format!(
                "NljBuildSideExec takes one child, got {}",
                children.len()
            ))
        })?;
        Ok(Arc::new(Self::new(child, self.policy)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if self.executes.fetch_add(1, Ordering::AcqRel) > 0
            && self.policy == BuildSidePolicy::RefuseFallback
            && let Some(refusal) = Self::fallback_refusal(&context)
        {
            return Err(refusal);
        }
        let fresh = reset_plan_states(Arc::clone(&self.inner))?;
        fresh.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn partition_statistics(
        &self,
        partition: Option<usize>,
    ) -> DataFusionResult<Arc<datafusion::common::Statistics>> {
        self.inner.partition_statistics(partition)
    }

    fn supports_limit_pushdown(&self) -> bool {
        self.inner.supports_limit_pushdown()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let policy = self.policy;
        self.inner
            .with_fetch(limit)
            .map(|inner| Arc::new(Self::new(inner, policy)) as Arc<dyn ExecutionPlan>)
    }

    fn fetch(&self) -> Option<usize> {
        self.inner.fetch()
    }
}

#[derive(Debug)]
pub(crate) struct NljBuildSideReset;

impl PhysicalOptimizerRule for NljBuildSideReset {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        plan.rewrite(&mut ResetWalk::default()).data()
    }

    fn name(&self) -> &'static str {
        "nlj_build_side_reset"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Default)]
struct ResetWalk {
    path: Vec<(usize, Vec<bool>)>,
}

impl TreeNodeRewriter for ResetWalk {
    type Node = Arc<dyn ExecutionPlan>;

    fn f_down(&mut self, node: Self::Node) -> DataFusionResult<Transformed<Self::Node>> {
        self.path
            .push((node.output_partitioning().partition_count(), Vec::new()));
        Ok(Transformed::no(node))
    }

    fn f_up(&mut self, node: Self::Node) -> DataFusionResult<Transformed<Self::Node>> {
        let (before, moved) = self.path.pop().unwrap_or_default();
        let node = restore_needs(node, &moved)?.transform_data(reset_join)?;
        let after = node.data.output_partitioning().partition_count();
        if let Some((_, siblings)) = self.path.last_mut() {
            siblings.push(after != before);
        }
        Ok(node)
    }
}

fn reset_join(
    plan: Arc<dyn ExecutionPlan>,
) -> DataFusionResult<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() else {
        return Ok(Transformed::no(plan));
    };
    let join_type = *join.join_type();
    let children = plan.children().into_iter().cloned().collect::<Vec<_>>();
    let Ok([left, right]): Result<[Arc<dyn ExecutionPlan>; 2], _> = children.try_into() else {
        return Ok(Transformed::no(plan));
    };
    let probe = without_probe_wrapper(&right)?;
    let unwrapped = probe.is_some();
    let right = probe.unwrap_or(right);
    let policy =
        BuildSidePolicy::for_join(join_type, right.output_partitioning().partition_count());
    let left = match reset_build_side(&left) {
        Some(reset) if reset.policy == policy && !unwrapped => return Ok(Transformed::no(plan)),
        Some(reset) if reset.policy == policy => left,
        Some(_) => with_policy(left, policy)?,
        None => Arc::new(NljBuildSideExec::new(left, policy)) as Arc<dyn ExecutionPlan>,
    };
    plan.with_new_children(vec![left, right])
        .map(Transformed::yes)
}

fn restore_needs(
    plan: Arc<dyn ExecutionPlan>,
    moved: &[bool],
) -> DataFusionResult<Transformed<Arc<dyn ExecutionPlan>>> {
    if !moved.contains(&true) {
        return Ok(Transformed::no(plan));
    }
    if let Some(width) = round_robin_width(&plan)
        && let [child] = plan.children()[..]
        && child.output_partitioning().partition_count() >= width
    {
        return Ok(Transformed::yes(Arc::clone(child)));
    }
    let distributions = plan.required_input_distribution();
    let mut orderings = plan.required_input_ordering();
    let mut merged = false;
    let mut children = Vec::with_capacity(moved.len());
    for (index, child) in plan.children().into_iter().enumerate() {
        let child = Arc::clone(child);
        let met = !moved.get(index).copied().unwrap_or(false)
            || distributions.get(index).is_none_or(|required| {
                child
                    .output_partitioning()
                    .satisfaction(required, child.equivalence_properties(), true)
                    .is_satisfied()
            });
        if met {
            children.push(child);
            continue;
        }
        let ordering = orderings.get_mut(index).and_then(Option::take);
        children.push(merge_of(child, ordering)?);
        merged = true;
    }
    if !merged {
        return Ok(Transformed::no(plan));
    }
    plan.with_new_children(children).map(Transformed::yes)
}

fn merge_of(
    child: Arc<dyn ExecutionPlan>,
    ordering: Option<OrderingRequirements>,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if let Some(required) = ordering
        && let Some(kept) = child.output_ordering().cloned()
        && child
            .equivalence_properties()
            .ordering_satisfy_requirement(required.into_single())?
    {
        return Ok(Arc::new(SortPreservingMergeExec::new(kept, child)));
    }
    Ok(Arc::new(CoalescePartitionsExec::new(child)))
}

fn reexecutes_statelessly(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.is::<ProjectionExec>() || node.is::<FilterExec>() || node.is::<CooperativeExec>()
}

fn reset_build_side(left: &Arc<dyn ExecutionPlan>) -> Option<&NljBuildSideExec> {
    let mut cursor = left;
    loop {
        if let Some(reset) = cursor.downcast_ref::<NljBuildSideExec>() {
            return Some(reset);
        }
        if !reexecutes_statelessly(cursor) {
            return None;
        }
        let [child] = cursor.children().try_into().ok()?;
        cursor = child;
    }
}

fn without_probe_wrapper(
    node: &Arc<dyn ExecutionPlan>,
) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(reset) = node.downcast_ref::<NljBuildSideExec>() {
        return Ok(Some(unmerged(&reset.inner)));
    }
    let fan_out = round_robin_width(node);
    if fan_out.is_none() && !reexecutes_statelessly(node) {
        return Ok(None);
    }
    let Ok([child]): Result<[&Arc<dyn ExecutionPlan>; 1], _> = node.children().try_into() else {
        return Ok(None);
    };
    let Some(inner) = without_probe_wrapper(child)? else {
        return Ok(None);
    };
    match fan_out {
        Some(width) if inner.output_partitioning().partition_count() >= width => Ok(Some(inner)),
        _ => Arc::clone(node).with_new_children(vec![inner]).map(Some),
    }
}

fn round_robin_width(node: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    match node.downcast_ref::<RepartitionExec>()?.partitioning() {
        Partitioning::RoundRobinBatch(width) => Some(*width),
        _ => None,
    }
}

fn unmerged(inner: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let merged = inner
        .downcast_ref::<CoalescePartitionsExec>()
        .map(CoalescePartitionsExec::input)
        .or_else(|| {
            inner
                .downcast_ref::<SortPreservingMergeExec>()
                .map(SortPreservingMergeExec::input)
        });
    match merged {
        Some(input) if inner.fetch().is_none() => Arc::clone(input),
        _ => Arc::clone(inner),
    }
}

fn with_policy(
    node: Arc<dyn ExecutionPlan>,
    policy: BuildSidePolicy,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if let Some(reset) = node.downcast_ref::<NljBuildSideExec>() {
        return Ok(Arc::new(NljBuildSideExec::new(
            Arc::clone(&reset.inner),
            policy,
        )));
    }
    let children = node
        .children()
        .into_iter()
        .map(|child| with_policy(Arc::clone(child), policy))
        .collect::<DataFusionResult<Vec<_>>>()?;
    node.with_new_children(children)
}

#[cfg(test)]
mod tests;
