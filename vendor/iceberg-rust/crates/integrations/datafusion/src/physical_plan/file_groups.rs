use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{RecordBatch, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::execute_stream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::expr::Predicate;
use iceberg::scan::{
    ArrowRecordBatchStream, CombinedScanTask, FileScanTask, PartitionWork, ScanFilterMode,
    assign_partition_work, stream_partition_work,
};
use iceberg::spec::{DataFile, PartitionSpecRef};
use iceberg::table::Table;
use iceberg::writer::partitioning::fanout_writer::ascending_partition_order;

use super::row_lineage::{StreamingDataFileWriter, cow_scan};
use super::scan_knobs::{ScanKnobs, scan_knobs_from_context};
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

pub fn split_files_by_size(
    tasks: &[FileScanTask],
    max_groups: usize,
    min_group_bytes: usize,
) -> Vec<Vec<FileScanTask>> {
    let size = |task: &FileScanTask| u128::from(task.file_size_in_bytes.max(1));
    let total: u128 = tasks.iter().map(size).sum();
    let filled = usize::try_from(total / min_group_bytes.max(1) as u128).unwrap_or(usize::MAX);
    let count = max_groups.min(tasks.len()).min(filled);
    if count <= 1 {
        return vec![tasks.to_vec()];
    }
    let mut tasks = tasks.to_vec();
    tasks.sort_by(|left, right| match (&left.partition, &right.partition) {
        (Some(left), Some(right)) => ascending_partition_order(left, right),
        (left, right) => left.is_some().cmp(&right.is_some()),
    });
    if count == tasks.len() {
        return tasks.into_iter().map(|task| vec![task]).collect();
    }
    let mut groups = vec![Vec::new(); count];
    let mut before = 0_u128;
    for task in tasks {
        let bytes = size(&task);
        let group = (2 * before + bytes) * count as u128 / (2 * total);
        let group = usize::try_from(group).map_or(count - 1, |group| group.min(count - 1));
        groups[group].push(task);
        before += bytes;
    }
    groups.retain(|group| !group.is_empty());
    groups
}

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
        let tasks = cow_scan(table, table_schema, scan_snapshot_id, prune)?
            .plan_files()
            .await
            .map_err(to_datafusion_error)?
            .try_collect()
            .await
            .map_err(to_datafusion_error)?;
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
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("matched", DataType::UInt64, false),
        ]));
        let found = Arc::clone(&schema);
        let run: RunGroup = Arc::new(move |_, batches| {
            let matched = Arc::clone(&matched);
            let found = Arc::clone(&found);
            batches
                .map(move |batch| {
                    let batch = batch.map_err(to_datafusion_error)?;
                    let (files, rows): (Vec<_>, Vec<_>) = matched(&batch)?.into_iter().unzip();
                    Ok(RecordBatch::try_new(
                        Arc::clone(&found),
                        vec![
                            Arc::new(StringArray::from(files)),
                            Arc::new(UInt64Array::from(rows)),
                        ],
                    )?)
                })
                .boxed()
        });
        let mut results = self.run(self.groups(&self.tasks, self.partitions(), 0), schema, run)?;
        let mut total = 0;
        let mut affected = HashSet::new();
        while let Some(batch) = results.try_next().await? {
            let files = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| unexpected_column("file"))?;
            let rows = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| unexpected_column("matched"))?;
            for (file, rows) in files.iter().flatten().zip(rows.values()) {
                total += rows;
                if !affected.contains(file) {
                    affected.insert(file.to_string());
                }
            }
        }
        Ok((total, affected))
    }

    pub(super) async fn rewrite(
        &self,
        affected: &HashSet<String>,
        partition_spec: PartitionSpecRef,
        assigned: &[String],
        rewrite: RewriteRows,
    ) -> DFResult<Vec<DataFile>> {
        let tasks: Vec<FileScanTask> = self
            .tasks
            .iter()
            .filter(|task| affected.contains(task.data_file_path()))
            .cloned()
            .collect();
        let writers = if self.writes_in_partitions(&tasks, &partition_spec, assigned) {
            self.partitions()
        } else {
            1
        };
        let schema = Arc::new(ArrowSchema::empty());
        let written: Arc<Mutex<BTreeMap<usize, Vec<DataFile>>>> = Arc::default();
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
                    let mut writer = None;
                    let rewritten = write_group(
                        &mut writer,
                        &table,
                        partition_spec,
                        batches,
                        &rewrite,
                        &stop,
                    )
                    .await;
                    let closed = match writer {
                        Some(writer) => writer.finish().await,
                        None => Ok(Vec::new()),
                    };
                    let recorded = closed.and_then(|files| {
                        written
                            .lock()
                            .map_err(|_| poisoned_collector())?
                            .insert(index, files);
                        Ok(())
                    });
                    rewritten
                        .and(recorded)
                        .inspect_err(|_| stop.store(true, Ordering::SeqCst))?;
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
        let groups = self.groups(&tasks, writers, min_file_group_bytes);
        let mut results = self.run(groups, schema, run)?;
        let mut outcome = Ok(());
        while let Some(result) = results.next().await {
            if outcome.is_ok() {
                outcome = result.map(|_| ());
            }
        }
        let files: Vec<DataFile> =
            std::mem::take(&mut *written.lock().map_err(|_| poisoned_collector())?)
                .into_values()
                .flatten()
                .collect();
        if let Err(error) = outcome {
            for file in &files {
                let _ = self.table.file_io().delete(file.file_path()).await;
            }
            return Err(error);
        }
        Ok(files)
    }

    fn partitions(&self) -> usize {
        if self.knobs.multi_partition_scan {
            self.knobs.target_partitions
        } else {
            1
        }
    }

    fn writes_in_partitions(
        &self,
        tasks: &[FileScanTask],
        partition_spec: &PartitionSpecRef,
        assigned: &[String],
    ) -> bool {
        let metadata = self.table.metadata();
        if !metadata.default_sort_order().is_unsorted() {
            return false;
        }
        if partition_spec.is_unpartitioned() {
            return true;
        }
        let columns = metadata.current_schema().as_struct();
        tasks.iter().all(|task| {
            task.partition_spec
                .as_ref()
                .is_some_and(|written| written.spec_id() == partition_spec.spec_id())
        }) && (assigned.is_empty()
            || partition_spec.fields().iter().all(|field| {
                columns
                    .field_by_id(field.source_id)
                    .is_some_and(|source| !assigned.contains(&source.name))
            }))
    }

    fn groups(
        &self,
        tasks: &[FileScanTask],
        max_groups: usize,
        min_group_bytes: usize,
    ) -> Vec<PartitionWork> {
        let groups: Vec<CombinedScanTask> = split_files_by_size(tasks, max_groups, min_group_bytes)
            .into_iter()
            .map(CombinedScanTask::new)
            .collect();
        let count = groups.len();
        assign_partition_work(0, ScanFilterMode::FilePruneOnly, groups, count)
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
    writer: &mut Option<StreamingDataFileWriter>,
    table: &Table,
    partition_spec: PartitionSpecRef,
    mut batches: ArrowRecordBatchStream,
    rewrite: &RewriteRows,
    stop: &AtomicBool,
) -> DFResult<()> {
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
    Ok(())
}

fn unexpected_column(name: &str) -> DataFusionError {
    DataFusionError::Internal(format!(
        "copy-on-write result column `{name}` has another type"
    ))
}

fn poisoned_collector() -> DataFusionError {
    DataFusionError::Execution("the copy-on-write file collector lock was poisoned".into())
}
