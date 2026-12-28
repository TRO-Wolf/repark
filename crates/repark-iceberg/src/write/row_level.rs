use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, execute_stream,
};
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt};
use iceberg::spec::DataFile;
use iceberg::table::Table;

use crate::catalog::uuid_presentation::stored_arrow_schema;
use crate::write::concurrency::{WriteConcurrency, concurrency_from_ctx};
use crate::write::distribution::{
    default_sort_is_declared, distribution_is_none, hash_distribution,
};
use crate::write::merge::cast_one_batch_to_write_schema;
use crate::write::merge::row_lineage::rows_schema_for_table;
use crate::write::merge::session_staging::write_new_data_files_from_stream_with;
use crate::write::partition_write::write_row_level_files_from_plan;
use crate::write::write_options::WriterStagingOverrides;

pub(crate) struct RowLevelWrite<'a> {
    table: &'a Table,
    write_schema: &'a SchemaRef,
    staging: &'a WriterStagingOverrides,
    concurrency: WriteConcurrency,
    context: Arc<TaskContext>,
}

impl<'a> RowLevelWrite<'a> {
    pub(crate) fn new(
        ctx: &SessionContext,
        table: &'a Table,
        write_schema: &'a SchemaRef,
        staging: &'a WriterStagingOverrides,
    ) -> Self {
        Self {
            table,
            write_schema,
            staging,
            concurrency: concurrency_from_ctx(ctx),
            context: ctx.task_ctx(),
        }
    }

    pub(crate) fn writers_for_rewrite(&self, affected: &[DataFile]) -> usize {
        if self.concurrency.max_concurrent_files <= 1 {
            return 1;
        }
        let config = self.context.session_config();
        let bytes: u64 = affected.iter().map(DataFile::file_size_in_bytes).sum();
        let min_bytes = config.options().optimizer.repartition_file_min_size.max(1);
        let filled = usize::try_from(bytes).unwrap_or(usize::MAX) / min_bytes;
        config
            .target_partitions()
            .min(affected.len())
            .min(filled)
            .max(1)
    }

    pub(crate) async fn write_new_rows(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Vec<DataFile>> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let writers = self.concurrency.max_concurrent_files;
        if writers <= 1 || !self.writes_in_partitions() {
            return self.write_in_one_task(inputs, writers).await;
        }
        let in_order = inputs
            .into_iter()
            .map(|input| Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>)
            .collect();
        let rows = Arc::new(RowInputExec::new(
            self.table,
            self.write_schema,
            in_order,
            1,
        ));
        let dealt = if self.is_unpartitioned() || distribution_is_none(self.table)? {
            Arc::new(RepartitionExec::try_new(
                rows,
                Partitioning::RoundRobinBatch(writers),
            )?)
        } else {
            hash_distribution(self.table, rows, writers)?
        };
        self.write_partitions(dealt).await
    }

    pub(crate) async fn write_rows(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        writers: usize,
    ) -> Result<Vec<DataFile>> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        if writers <= 1 || !self.writes_in_partitions() {
            return self.write_in_one_task(inputs, writers).await;
        }
        let unrouted = self.is_unpartitioned() || distribution_is_none(self.table)?;
        let partitions = if unrouted {
            writers
        } else {
            inputs
                .iter()
                .map(|input| input.output_partitioning().partition_count())
                .max()
                .unwrap_or(writers)
        };
        let rows = RowInputExec::new(self.table, self.write_schema, inputs, partitions);
        self.write_partitions(hash_distribution(self.table, Arc::new(rows), writers)?)
            .await
    }

    pub(crate) async fn write_rewritten_files(
        &self,
        rewrite: Arc<dyn ExecutionPlan>,
        rows_keep_their_partition: bool,
    ) -> Result<Vec<DataFile>> {
        let writers = match self.concurrency.max_concurrent_files {
            0 | 1 => 1,
            _ => rewrite.output_partitioning().partition_count(),
        };
        if writers <= 1 || default_sort_is_declared(self.table) {
            return self.write_in_one_task(vec![rewrite], writers).await;
        }
        if self.is_unpartitioned() || rows_keep_their_partition {
            return self.write_partitions(rewrite).await;
        }
        self.write_rows(vec![rewrite], writers).await
    }

    fn is_unpartitioned(&self) -> bool {
        self.table
            .metadata()
            .default_partition_spec()
            .is_unpartitioned()
    }

    fn writes_in_partitions(&self) -> bool {
        if default_sort_is_declared(self.table) {
            return false;
        }
        let metadata = self.table.metadata();
        let columns = metadata.current_schema().as_struct();
        metadata
            .default_partition_spec()
            .fields()
            .iter()
            .all(|field| columns.field_by_id(field.source_id).is_some())
    }

    async fn write_partitions(&self, rows: Arc<dyn ExecutionPlan>) -> Result<Vec<DataFile>> {
        write_row_level_files_from_plan(
            self.table,
            rows,
            Arc::clone(&self.context),
            self.write_schema,
            self.staging,
        )
        .await
    }

    async fn write_in_one_task(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        writers: usize,
    ) -> Result<Vec<DataFile>> {
        let streams = inputs
            .into_iter()
            .map(|input| execute_stream(input, Arc::clone(&self.context)))
            .collect::<Result<Vec<_>>>()?;
        write_new_data_files_from_stream_with(
            self.table,
            self.write_schema,
            futures::stream::iter(streams).flatten(),
            self.concurrency.with_max_concurrent_files(writers.max(1))?,
            self.staging,
        )
        .await
    }
}

pub(crate) fn rows_in_memory(batches: Vec<RecordBatch>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(first) = batches.first() else {
        return Ok(None);
    };
    let schema = first.schema();
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[batches], schema, None)?;
    Ok(Some(source))
}

#[derive(Debug)]
struct RowInputExec {
    inputs: Vec<Arc<dyn ExecutionPlan>>,
    stored_schema: SchemaRef,
    rows_schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl RowInputExec {
    fn new(
        table: &Table,
        write_schema: &SchemaRef,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        partitions: usize,
    ) -> Self {
        let stored_schema = stored_arrow_schema(write_schema, table.metadata().current_schema());
        let rows_schema = rows_schema_for_table(&stored_schema, table);
        Self::with_schemas(stored_schema, rows_schema, inputs, partitions)
    }

    fn with_schemas(
        stored_schema: SchemaRef,
        rows_schema: SchemaRef,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        partitions: usize,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&rows_schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            inputs,
            stored_schema,
            rows_schema,
            properties,
        }
    }

    fn partitions(&self) -> usize {
        self.properties.output_partitioning().partition_count()
    }
}

impl DisplayAs for RowInputExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut Formatter) -> std::fmt::Result {
        write!(
            formatter,
            "RowInputExec: inputs={}, partitions={}",
            self.inputs.len(),
            self.partitions()
        )
    }
}

impl ExecutionPlan for RowInputExec {
    fn name(&self) -> &'static str {
        "RowInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().collect()
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution; self.inputs.len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![true; self.inputs.len()]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false; self.inputs.len()]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::with_schemas(
            Arc::clone(&self.stored_schema),
            Arc::clone(&self.rows_schema),
            children,
            self.partitions(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut streams = Vec::new();
        for input in &self.inputs {
            let count = input.output_partitioning().partition_count();
            for source in (partition..count).step_by(self.partitions()) {
                streams.push(input.execute(source, Arc::clone(&context))?);
            }
        }
        let stored_schema = Arc::clone(&self.stored_schema);
        let rows_schema = Arc::clone(&self.rows_schema);
        let rows = if self.partitions() == 1 {
            futures::stream::iter(streams).flatten().boxed()
        } else {
            futures::stream::select_all(streams).boxed()
        };
        let rows = rows
            .try_filter(|batch| futures::future::ready(batch.num_rows() > 0))
            .map(move |batch| conform_rows(&stored_schema, &rows_schema, &batch?));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.rows_schema),
            rows,
        )))
    }
}

fn conform_rows(
    stored_schema: &SchemaRef,
    rows_schema: &SchemaRef,
    batch: &RecordBatch,
) -> Result<RecordBatch> {
    let stored = cast_one_batch_to_write_schema(stored_schema, batch)?;
    let mut columns = stored.columns().to_vec();
    for field in rows_schema.fields().iter().skip(columns.len()) {
        columns.push(match batch.column_by_name(field.name()) {
            Some(column) => cast_with_options(
                column,
                &DataType::Int64,
                &CastOptions {
                    safe: false,
                    ..CastOptions::default()
                },
            )?,
            None => Arc::new(Int64Array::new_null(batch.num_rows())),
        });
    }
    RecordBatch::try_new(Arc::clone(rows_schema), columns).map_err(DataFusionError::from)
}
