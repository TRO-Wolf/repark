use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::execute_stream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
pub use iceberg::dml::split_files_by_size;
use iceberg::dml::{
    MatchedFiles, RewrittenFiles, affected_tasks, copy_on_write_tasks, matched_files_batch,
    matched_files_schema, partition_work, writes_in_partitions,
};
use iceberg::expr::Predicate;
use iceberg::scan::{ArrowRecordBatchStream, FileScanTask, PartitionWork, stream_partition_work};
use iceberg::spec::{DataFile, PartitionSpecRef};
use iceberg::table::Table;

use super::row_lineage::StreamingDataFileWriter;
use super::scan_knobs::{ScanKnobs, scan_knobs_from_context};
use crate::error::dml_error;
use crate::to_datafusion_error;

pub(super) type MatchedRows =
    Arc<dyn Fn(&RecordBatch) -> DFResult<HashMap<String, u64>> + Send + Sync>;
pub(super) type RewriteRows =
    Arc<dyn Fn(&RecordBatch) -> DFResult<Option<RecordBatch>> + Send + Sync>;
type RunGroup = Arc<
    dyn Fn(usize, ArrowRecordBatchStream) -> BoxStream<'static, DFResult<RecordBatch>>
        + Send
        + Sync,
>;

#[derive(Clone, Copy, Debug)]
pub struct SingleRewriteWriter;

pub(super) struct CopyOnWriteFiles {
    table: Table,
    tasks: Vec<FileScanTask>,
    context: Arc<TaskContext>,
    knobs: ScanKnobs,
}

impl CopyOnWriteFiles {
    pub(super) async fn plan(
        table: &Table,
        table_schema: &SchemaRef,
        scan_snapshot_id: Option<i64>,
        prune: Option<Predicate>,
        context: Arc<TaskContext>,
    ) -> DFResult<Self> {
        let tasks = copy_on_write_tasks(table, table_schema, scan_snapshot_id, prune)
            .await
            .map_err(dml_error)?;
        Ok(Self {
            table: table.clone(),
            tasks,
            knobs: scan_knobs_from_context(&context),
            context,
        })
    }

    pub(super) async fn matched_rows(
        &self,
        matched: MatchedRows,
    ) -> DFResult<(u64, HashSet<String>)> {
        let schema = matched_files_schema();
        let found = Arc::clone(&schema);
        let run: RunGroup = Arc::new(move |_, batches| {
            let matched = Arc::clone(&matched);
            let found = Arc::clone(&found);
            batches
                .map(move |batch| {
                    let batch = batch.map_err(to_datafusion_error)?;
                    Ok(matched_files_batch(&found, matched(&batch)?)?)
                })
                .boxed()
        });
        let mut results = self.run(
            partition_work(&self.tasks, self.partitions(), 0),
            schema,
            run,
        )?;
        let mut found = MatchedFiles::default();
        while let Some(batch) = results.try_next().await? {
            found.add_batch(&batch).map_err(dml_error)?;
        }
        Ok((found.rows, found.files))
    }

    pub(super) async fn rewrite(
        &self,
        affected: &HashSet<String>,
        partition_spec: PartitionSpecRef,
        assigned: &[String],
        rewrite: RewriteRows,
    ) -> DFResult<Vec<DataFile>> {
        let tasks = affected_tasks(&self.tasks, affected);
        let session = self.context.session_config();
        let one_writer = session.get_extension::<SingleRewriteWriter>().is_some();
        let writers = if !one_writer
            && writes_in_partitions(&self.table, &tasks, &partition_spec, assigned)
        {
            self.partitions()
        } else {
            1
        };
        let schema = Arc::new(ArrowSchema::empty());
        let written: Arc<RewrittenFiles> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let run: RunGroup = {
            let table = self.table.clone();
            let written = Arc::clone(&written);
            Arc::new(move |index, batches| {
                let table = table.clone();
                let written = Arc::clone(&written);
                let stop = Arc::clone(&stop);
                let partition_spec = partition_spec.clone();
                let rewrite = Arc::clone(&rewrite);
                futures::stream::once(async move {
                    let files = write_group(&table, partition_spec, batches, &rewrite, &stop)
                        .await
                        .inspect_err(|_| stop.store(true, Ordering::SeqCst))?;
                    written.add(index, files).map_err(dml_error)?;
                    Ok(RecordBatch::new_empty(Arc::new(ArrowSchema::empty())))
                })
                .boxed()
            })
        };
        let min_file_group_bytes = self
            .context
            .session_config()
            .options()
            .optimizer
            .repartition_file_min_size;
        let groups = partition_work(&tasks, writers, min_file_group_bytes);
        let mut results = self.run(groups, schema, run)?;
        let mut outcome = Ok(());
        while let Some(result) = results.next().await {
            if outcome.is_ok() {
                outcome = result.map(|_| ());
            }
        }
        outcome?;
        written.take().map_err(dml_error)
    }

    fn partitions(&self) -> usize {
        if self.knobs.multi_partition_scan {
            self.knobs.target_partitions
        } else {
            1
        }
    }

    fn run(
        &self,
        groups: Vec<PartitionWork>,
        schema: SchemaRef,
        run: RunGroup,
    ) -> DFResult<SendableRecordBatchStream> {
        let files_at_once = self
            .knobs
            .data_file_concurrency
            .unwrap_or(1)
            .div_ceil(groups.len().max(1))
            .max(1);
        let streams = groups
            .into_iter()
            .enumerate()
            .map(|(index, work)| {
                Arc::new(FileGroup {
                    index,
                    work,
                    table: self.table.clone(),
                    files_at_once,
                    knobs: self.knobs,
                    schema: Arc::clone(&schema),
                    run: Arc::clone(&run),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        let plan = StreamingTableExec::try_new(schema, streams, None, vec![], false, None)?;
        execute_stream(Arc::new(plan), Arc::clone(&self.context))
    }
}

struct FileGroup {
    index: usize,
    work: PartitionWork,
    table: Table,
    files_at_once: usize,
    knobs: ScanKnobs,
    schema: SchemaRef,
    run: RunGroup,
}

impl Debug for FileGroup {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "FileGroup(index={}, files={})",
            self.index,
            self.work.tasks().count()
        )
    }
}

impl PartitionStream for FileGroup {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batches = stream_partition_work(
            self.table.file_io().clone(),
            &self.work,
            self.files_at_once,
            self.knobs.batch_size,
            true,
            self.knobs.row_selection_enabled,
            self.table.footer_cache(),
        );
        let results = match batches {
            Ok(batches) => (self.run)(self.index, batches),
            Err(error) => futures::stream::iter([Err(to_datafusion_error(error))]).boxed(),
        };
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            results,
        ))
    }
}

async fn write_group(
    table: &Table,
    partition_spec: PartitionSpecRef,
    mut batches: ArrowRecordBatchStream,
    rewrite: &RewriteRows,
    stop: &AtomicBool,
) -> DFResult<Vec<DataFile>> {
    let mut writer: Option<StreamingDataFileWriter> = None;
    while !stop.load(Ordering::SeqCst)
        && let Some(batch) = batches.try_next().await.map_err(to_datafusion_error)?
    {
        let Some(rows) = rewrite(&batch)? else {
            continue;
        };
        let open = match writer.as_mut() {
            Some(open) => open,
            None => writer.insert(StreamingDataFileWriter::try_new(
                table,
                partition_spec.clone(),
            )?),
        };
        open.write_batch(rows).await?;
    }
    match writer {
        Some(writer) if !stop.load(Ordering::SeqCst) => writer.finish().await,
        _ => Ok(Vec::new()),
    }
}
