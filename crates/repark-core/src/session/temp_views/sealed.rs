use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Statistics, internal_err};
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};

const NODE_NAME: &str = "SealedPlanExec";

#[derive(Debug)]
struct SealedPlanExec {
    inner: Arc<dyn ExecutionPlan>,
}

#[must_use]
pub fn seal_planned(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.is::<SealedPlanExec>() {
        return plan;
    }
    if holds_a_limit(&plan) {
        return Arc::new(SealedPlanExec { inner: plan });
    }
    without_its_own_yield_wrappers(plan)
}

fn without_its_own_yield_wrappers(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let wrapped = plan
        .exists(|node| Ok(node.is::<CooperativeExec>()))
        .unwrap_or(false);
    if !wrapped {
        return plan;
    }
    Arc::clone(&plan)
        .transform_up(|node| {
            let input = node
                .downcast_ref::<CooperativeExec>()
                .map(|wrapper| Arc::clone(wrapper.input()));
            Ok(match input {
                Some(input) => Transformed::yes(input),
                None => Transformed::no(node),
            })
        })
        .map_or(plan, |unwrapped| unwrapped.data)
}

fn holds_a_limit(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut pending = vec![plan];
    while let Some(node) = pending.pop() {
        if limits_its_rows(node) {
            return true;
        }
        pending.extend(node.children());
        pending.extend(sealed_inner(node.as_ref()));
    }
    false
}

fn limits_its_rows(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.fetch().is_some()
        || node.is::<GlobalLimitExec>()
        || node.is::<LocalLimitExec>()
        || node.is::<PartitionedTopKExec>()
}

#[must_use]
pub fn sealed_inner(plan: &dyn ExecutionPlan) -> Option<&Arc<dyn ExecutionPlan>> {
    plan.downcast_ref::<SealedPlanExec>()
        .map(|sealed| &sealed.inner)
}

impl DisplayAs for SealedPlanExec {
    fn fmt_as(&self, mode: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        match mode {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(formatter, "{NODE_NAME}: ")?;
                self.inner.fmt_as(mode, formatter)
            }
            DisplayFormatType::TreeRender => write!(formatter, "inner={}", self.inner.name()),
        }
    }
}

impl ExecutionPlan for SealedPlanExec {
    fn name(&self) -> &str {
        NODE_NAME
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("{NODE_NAME} takes no child, got {}", children.len())
        }
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            inner: reset_plan_states(Arc::clone(&self.inner))?,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.inner.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.inner.metrics()
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let statistics = self.inner.partition_statistics(partition)?;
        Ok(Arc::new(Arc::unwrap_or_clone(statistics).to_inexact()))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::{ExecutionPlanProperties, Partitioning, collect, displayable};
    use datafusion::prelude::SessionContext;

    use super::*;

    fn rows(partitions: i32) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batches = (0..partitions)
            .map(|index| {
                let values = (1..=4).map(|row| row + 4 * index).collect::<Vec<_>>();
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(values))],
                )
                .unwrap_or_else(|error| panic!("batch: {error}"));
                vec![batch]
            })
            .collect::<Vec<_>>();
        MemorySourceConfig::try_new_exec(&batches, schema, None)
            .unwrap_or_else(|error| panic!("memory source: {error}"))
    }

    fn fetched(partitions: i32, fetch: usize) -> Arc<dyn ExecutionPlan> {
        rows(partitions)
            .with_fetch(Some(fetch))
            .unwrap_or_else(|| panic!("a memory source takes a fetch"))
    }

    fn is_sealed(plan: &Arc<dyn ExecutionPlan>) -> bool {
        let sealed = seal_planned(Arc::clone(plan));
        let held = sealed_inner(sealed.as_ref()).is_some_and(|inner| Arc::ptr_eq(inner, plan));
        assert!(held || Arc::ptr_eq(&sealed, plan));
        held
    }

    #[test]
    fn a_plan_without_a_limit_is_handed_back_as_it_is() {
        let scan = rows(3);
        let merged: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(rows(3)));
        for plan in [scan, merged] {
            assert!(
                !is_sealed(&plan),
                "{}",
                displayable(plan.as_ref()).one_line()
            );
            let statistics = seal_planned(plan)
                .partition_statistics(None)
                .unwrap_or_else(|error| panic!("statistics: {error}"));
            assert_eq!(statistics.num_rows, Precision::Exact(12));
        }
    }

    #[test]
    fn a_plan_with_an_operator_that_reports_a_fetch_is_sealed() {
        let at_the_root = fetched(2, 3);
        let below: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(fetched(2, 3), Partitioning::RoundRobinBatch(4))
                .unwrap_or_else(|error| panic!("repartition: {error}")),
        );
        assert!(is_sealed(&at_the_root));
        assert!(is_sealed(&below));
    }

    #[test]
    fn a_limit_operator_is_a_limit_even_when_it_only_skips() {
        let skipped: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(rows(1), 1, None));
        assert!(skipped.fetch().is_none());
        let local: Arc<dyn ExecutionPlan> = Arc::new(LocalLimitExec::new(rows(2), 3));
        assert!(is_sealed(&skipped));
        assert!(is_sealed(&local));
    }

    #[test]
    fn a_window_top_n_is_a_limit() {
        let input = rows(2);
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
            col("id", input.schema().as_ref()).unwrap_or_else(|error| panic!("id: {error}")),
        )])
        .unwrap_or_else(|| panic!("an ordering of one key"));
        let top: Arc<dyn ExecutionPlan> = Arc::new(
            PartitionedTopKExec::try_new(input, ordering, 0, 2)
                .unwrap_or_else(|error| panic!("window top-n: {error}")),
        );
        assert!(is_sealed(&top));
    }

    #[test]
    fn a_plan_over_a_sealed_plan_is_sealed() {
        let nested = seal_planned(fetched(2, 3));
        assert!(sealed_inner(nested.as_ref()).is_some());
        let over: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(nested, Partitioning::RoundRobinBatch(4))
                .unwrap_or_else(|error| panic!("repartition: {error}")),
        );
        assert!(is_sealed(&over));
    }

    #[test]
    fn a_sealed_plan_has_no_child_and_keeps_the_inner_properties() {
        let inner = fetched(3, 2);
        let sealed = seal_planned(Arc::clone(&inner));
        assert!(sealed.children().is_empty());
        assert!(Arc::ptr_eq(sealed.properties(), inner.properties()));
        assert_eq!(sealed.output_partitioning().partition_count(), 3);
        assert!(sealed_inner(inner.as_ref()).is_none());
        assert!(Arc::ptr_eq(&seal_planned(Arc::clone(&sealed)), &sealed));
        assert!(Arc::clone(&sealed).with_new_children(vec![inner]).is_err());
    }

    #[test]
    fn a_sealed_plan_reports_no_exact_count() {
        let skipped: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(rows(1), 1, None));
        for inner in [fetched(2, 3), skipped] {
            let exact = inner
                .partition_statistics(None)
                .unwrap_or_else(|error| panic!("inner statistics: {error}"));
            assert!(
                matches!(exact.num_rows, Precision::Exact(_)),
                "{:?}",
                exact.num_rows
            );
            let statistics = seal_planned(inner)
                .partition_statistics(None)
                .unwrap_or_else(|error| panic!("sealed statistics: {error}"));
            assert!(
                matches!(statistics.num_rows, Precision::Inexact(_)),
                "{:?}",
                statistics.num_rows
            );
            assert!(
                statistics
                    .column_statistics
                    .iter()
                    .all(|column| !matches!(column.null_count, Precision::Exact(_)))
            );
        }
    }

    #[tokio::test]
    async fn a_sealed_plan_runs_what_it_holds_and_names_it_on_one_line() {
        let sealed = seal_planned(Arc::new(GlobalLimitExec::new(rows(1), 1, Some(2))));
        let line = "SealedPlanExec: GlobalLimitExec: skip=1, fetch=2\n";
        assert_eq!(displayable(sealed.as_ref()).one_line().to_string(), line);
        assert_eq!(displayable(sealed.as_ref()).indent(false).to_string(), line);
        assert_eq!(displayable(sealed.as_ref()).indent(true).to_string(), line);
        let context = SessionContext::new().task_ctx();
        let batches = collect(Arc::clone(&sealed), Arc::clone(&context))
            .await
            .unwrap_or_else(|error| panic!("collect: {error}"));
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let reset = Arc::clone(&sealed)
            .reset_state()
            .unwrap_or_else(|error| panic!("reset: {error}"));
        assert!(reset.children().is_empty());
        assert!(sealed_inner(reset.as_ref()).is_some());
        let again = collect(reset, context)
            .await
            .unwrap_or_else(|error| panic!("collect again: {error}"));
        assert_eq!(again.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }

    #[tokio::test]
    async fn the_files_under_a_seal_stay_the_input_files() {
        let scratch = tempfile::TempDir::new().unwrap_or_else(|error| panic!("scratch: {error}"));
        let path = scratch.path().join("part-0.parquet");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap_or_else(|error| panic!("batch: {error}"));
        let file = std::fs::File::create(&path).unwrap_or_else(|error| panic!("file: {error}"));
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None)
            .unwrap_or_else(|error| panic!("writer: {error}"));
        writer
            .write(&batch)
            .unwrap_or_else(|error| panic!("write: {error}"));
        writer
            .close()
            .unwrap_or_else(|error| panic!("close: {error}"));
        let context = SessionContext::new();
        let plan = context
            .read_parquet(
                path.to_string_lossy().as_ref(),
                datafusion::prelude::ParquetReadOptions::default(),
            )
            .await
            .and_then(|frame| frame.limit(0, Some(2)))
            .unwrap_or_else(|error| panic!("read: {error}"))
            .create_physical_plan()
            .await
            .unwrap_or_else(|error| panic!("plan: {error}"));
        let open = crate::input_files(&plan);
        assert_eq!(open.len(), 1, "{open:?}");
        let sealed = seal_planned(plan);
        assert!(sealed_inner(sealed.as_ref()).is_some());
        assert_eq!(crate::input_files(&sealed), open);
    }
}
