use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Statistics, internal_err};
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    displayable,
};

const NODE_NAME: &str = "SealedPlanExec";

#[derive(Debug)]
struct SealedPlanExec {
    inner: Arc<dyn ExecutionPlan>,
    exact: bool,
}

#[must_use]
pub fn seal_planned(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.is::<SealedPlanExec>() {
        return plan;
    }
    let exact = !holds_a_limit(&plan);
    Arc::new(SealedPlanExec { inner: plan, exact })
}

fn holds_a_limit(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.exists(|node| Ok(node.fetch().is_some() || node.is::<GlobalLimitExec>()))
        .unwrap_or(true)
}

#[must_use]
pub fn sealed_inner(plan: &dyn ExecutionPlan) -> Option<&Arc<dyn ExecutionPlan>> {
    plan.downcast_ref::<SealedPlanExec>()
        .map(|sealed| &sealed.inner)
}

impl DisplayAs for SealedPlanExec {
    fn fmt_as(&self, mode: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        match mode {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                formatter,
                "{NODE_NAME}: {}",
                displayable(self.inner.as_ref()).one_line()
            ),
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
            exact: self.exact,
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
        if self.exact {
            return Ok(statistics);
        }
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
    use datafusion::physical_plan::{ExecutionPlanProperties, collect};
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

    #[test]
    fn a_sealed_plan_has_no_child_and_keeps_the_inner_properties() {
        let inner = rows(3);
        let sealed = seal_planned(Arc::clone(&inner));
        assert!(sealed.children().is_empty());
        assert!(Arc::ptr_eq(sealed.properties(), inner.properties()));
        assert_eq!(sealed.output_partitioning().partition_count(), 3);
        assert!(
            sealed_inner(sealed.as_ref()).is_some_and(|found| Arc::ptr_eq(found, &inner)),
            "the seal hands back the plan it holds"
        );
        assert!(sealed_inner(inner.as_ref()).is_none());
        assert!(Arc::ptr_eq(&seal_planned(Arc::clone(&sealed)), &sealed));
        assert!(Arc::clone(&sealed).with_new_children(vec![inner]).is_err());
    }

    #[test]
    fn a_sealed_plan_that_holds_a_limit_reports_no_exact_count() {
        let fetched = rows(2)
            .with_fetch(Some(3))
            .unwrap_or_else(|| panic!("a memory source takes a fetch"));
        let skipped: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(rows(1), 1, None));
        for inner in [fetched, skipped] {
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

    #[test]
    fn a_sealed_plan_without_a_limit_keeps_its_exact_count() {
        let statistics = seal_planned(rows(2))
            .partition_statistics(None)
            .unwrap_or_else(|error| panic!("sealed statistics: {error}"));
        assert_eq!(statistics.num_rows, Precision::Exact(8));
        assert!(matches!(
            statistics
                .column_statistics
                .first()
                .map(|column| &column.null_count),
            Some(Precision::Exact(0))
        ));
    }

    #[tokio::test]
    async fn a_sealed_plan_runs_what_it_holds_and_names_it() {
        let sealed = seal_planned(rows(2));
        let line = displayable(sealed.as_ref()).one_line().to_string();
        assert!(line.starts_with("SealedPlanExec: DataSourceExec"), "{line}");
        let context = SessionContext::new().task_ctx();
        let batches = collect(Arc::clone(&sealed), Arc::clone(&context))
            .await
            .unwrap_or_else(|error| panic!("collect: {error}"));
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 8);
        let reset = Arc::clone(&sealed)
            .reset_state()
            .unwrap_or_else(|error| panic!("reset: {error}"));
        assert!(reset.children().is_empty());
        assert!(sealed_inner(reset.as_ref()).is_some());
        let again = collect(reset, context)
            .await
            .unwrap_or_else(|error| panic!("collect again: {error}"));
        assert_eq!(again.iter().map(RecordBatch::num_rows).sum::<usize>(), 8);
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
            .unwrap_or_else(|error| panic!("read: {error}"))
            .create_physical_plan()
            .await
            .unwrap_or_else(|error| panic!("plan: {error}"));
        let open = crate::input_files(&plan);
        assert_eq!(open.len(), 1, "{open:?}");
        assert_eq!(crate::input_files(&seal_planned(plan)), open);
    }
}
