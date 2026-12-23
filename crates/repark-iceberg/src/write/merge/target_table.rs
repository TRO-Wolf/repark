use std::fmt::Formatter;
use std::num::NonZeroUsize;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::{Precision, Statistics};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use iceberg::scan::FileScanTask;
use iceberg_datafusion::split_files_by_size;

use super::cow_scratch::register_scratch_provider;
use super::{POS_COL, TargetScanStream};

pub(crate) fn register_target_scan(ctx: &SessionContext, scan: TargetScanStream) -> Result<String> {
    let provider = TargetScanTable {
        scan: Arc::new(scan),
    };
    register_scratch_provider(ctx, Arc::new(provider), "merge_target")
}

pub(crate) fn split_tasks(
    tasks: &[FileScanTask],
    target_partitions: usize,
    file_concurrency: Option<usize>,
    min_group_bytes: usize,
) -> Vec<Vec<FileScanTask>> {
    let partitions =
        file_concurrency.map_or(target_partitions, |limit| limit.min(target_partitions));
    split_files_by_size(tasks, partitions, min_group_bytes)
}

pub(crate) fn files_at_once(
    file_concurrency: Option<usize>,
    partitions: usize,
    files: usize,
) -> usize {
    let limit = file_concurrency
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, NonZeroUsize::get));
    limit.div_ceil(partitions.max(1)).clamp(1, files.max(1))
}

#[derive(Debug)]
struct TargetScanTable {
    scan: Arc<TargetScanStream>,
}

#[async_trait]
impl TableProvider for TargetScanTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.scan.scan_schema())
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let tasks = self.scan.planned_tasks().await?;
        let partitions = split_tasks(
            tasks.as_ref(),
            state.config().target_partitions(),
            self.scan.file_concurrency(),
            0,
        );
        Ok(Arc::new(TargetScanExec::try_new(
            Arc::clone(&self.scan),
            partitions,
            projection.map_or_else(
                || (0..self.scan.scan_schema().fields().len()).collect(),
                Clone::clone,
            ),
        )?))
    }
}

#[derive(Debug)]
struct TargetScanExec {
    scan: Arc<TargetScanStream>,
    partitions: Vec<Vec<FileScanTask>>,
    columns: Vec<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl TargetScanExec {
    fn try_new(
        scan: Arc<TargetScanStream>,
        partitions: Vec<Vec<FileScanTask>>,
        columns: Vec<usize>,
    ) -> Result<Self> {
        let schema = Arc::new(scan.scan_schema().project(&columns)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            scan,
            partitions,
            columns,
            schema,
            properties,
        })
    }

    fn tasks(&self, partition: usize) -> Result<&Vec<FileScanTask>> {
        self.partitions.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "target scan partition {partition} is outside its {} partitions",
                self.partitions.len()
            ))
        })
    }
}

impl DisplayAs for TargetScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut Formatter) -> std::fmt::Result {
        write!(
            formatter,
            "TargetScanExec: files={}, partitions={}",
            self.partitions.iter().map(Vec::len).sum::<usize>(),
            self.partitions.len()
        )
    }
}

impl ExecutionPlan for TargetScanExec {
    fn name(&self) -> &'static str {
        "TargetScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let rows: Option<u64> = match partition {
            Some(partition) => self
                .tasks(partition)?
                .iter()
                .map(|task| task.record_count)
                .sum(),
            None => self
                .partitions
                .iter()
                .flatten()
                .map(|task| task.record_count)
                .sum(),
        };
        let mut statistics = Statistics::new_unknown(&self.schema);
        if let Some(rows) = rows.and_then(|rows| usize::try_from(rows).ok()) {
            statistics.num_rows = Precision::Inexact(rows);
        }
        Ok(Arc::new(statistics))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let tasks = self.tasks(partition)?.clone();
        let at_once = files_at_once(
            self.scan.file_concurrency(),
            self.partitions.len(),
            tasks.len(),
        );
        let batch_size = context.session_config().batch_size();
        let batches = if self.columns.is_empty() {
            let position = self.scan.scan_schema().index_of(POS_COL)?;
            self.scan
                .read_columns(tasks, &[position], at_once, batch_size)?
                .map(|batch| Ok(batch?.project(&[])?))
                .boxed()
        } else {
            self.scan
                .read_columns(tasks, &self.columns, at_once, batch_size)?
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}
