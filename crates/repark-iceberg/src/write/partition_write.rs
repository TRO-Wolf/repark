use std::collections::{BTreeMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    execute_stream,
};
use futures::{Stream, StreamExt};
use iceberg::spec::DataFile;
use iceberg::table::Table;

use crate::write::append::write_partitioned_data_files_from_stream_with_concurrency;
use crate::write::concurrency::{WriteConcurrency, concurrency_from_task};
use crate::write::distribution::hash_distribution;
use crate::write::file_order::{ascending_partition_order, stable_commit_order};
use crate::write::merge::session_staging::write_new_data_files_from_stream_with;
use crate::write::merge::write_data_files_from_stream_with_concurrency;
use crate::write::write_options::WriterStagingOverrides;

pub const WRITTEN_FILES_COL_NAME: &str = "written_files";

type FileCollector = Arc<Mutex<BTreeMap<usize, Vec<DataFile>>>>;

#[derive(Debug, Clone)]
enum PartitionRows {
    Append {
        case_insensitive: bool,
    },
    RowLevel {
        write_schema: SchemaRef,
        staging: WriterStagingOverrides,
    },
}

impl PartitionRows {
    fn closes_files_on_failure(&self) -> bool {
        matches!(self, Self::RowLevel { .. })
    }
}

type SourceError = Arc<Mutex<Option<DataFusionError>>>;

fn end_at_error(
    close_files: bool,
    source_error: &SourceError,
    item: Result<RecordBatch>,
) -> Option<Result<RecordBatch>> {
    match item {
        Err(error) if close_files => {
            let mut held = source_error.lock().unwrap_or_else(PoisonError::into_inner);
            *held = Some(error);
            None
        }
        item => Some(item),
    }
}

fn take_error(source_error: &SourceError) -> Option<DataFusionError> {
    source_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
}

pub struct IcebergPartitionWriteExec {
    table: Table,
    input: Arc<dyn ExecutionPlan>,
    writers: usize,
    collected: FileCollector,
    aborted: Arc<AtomicBool>,
    result_schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
    rows: PartitionRows,
}

impl Debug for IcebergPartitionWriteExec {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IcebergPartitionWriteExec")
            .field("table", &self.table.identifier().to_string())
            .field("input", &self.input)
            .field("writers", &self.writers)
            .field(
                "collected",
                &self.collected.lock().map(|files| files.len()).ok(),
            )
            .field("aborted", &self.aborted)
            .field("result_schema", &self.result_schema)
            .field("plan_properties", &self.plan_properties)
            .field("rows", &self.rows)
            .finish()
    }
}

impl DisplayAs for IcebergPartitionWriteExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut Formatter) -> std::fmt::Result {
        write!(
            formatter,
            "IcebergPartitionWriteExec: table={}, writers={}",
            self.table.identifier(),
            self.writers
        )
    }
}

impl IcebergPartitionWriteExec {
    fn new(
        table: Table,
        input: Arc<dyn ExecutionPlan>,
        writers: usize,
        collected: FileCollector,
        rows: PartitionRows,
    ) -> Self {
        let result_schema = result_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&result_schema)),
            Partitioning::UnknownPartitioning(writers),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            table,
            input,
            writers,
            collected,
            aborted: Arc::new(AtomicBool::new(false)),
            result_schema,
            plan_properties,
            rows,
        }
    }
}

impl ExecutionPlan for IcebergPartitionWriteExec {
    fn name(&self) -> &'static str {
        "IcebergPartitionWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true; self.children().len()]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [child] = <[Arc<dyn ExecutionPlan>; 1]>::try_from(children).map_err(|children| {
            DataFusionError::Internal(format!(
                "IcebergPartitionWriteExec expects exactly one child, got {}",
                children.len()
            ))
        })?;
        Ok(Arc::new(Self::new(
            self.table.clone(),
            child,
            self.writers,
            Arc::clone(&self.collected),
            self.rows.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let table = self.table.clone();
        let collected = Arc::clone(&self.collected);
        let result_schema = Arc::clone(&self.result_schema);
        let one_writer = concurrency_from_task(&context).with_max_concurrent_files(1)?;
        let raise_abort = Arc::clone(&self.aborted);
        let observe_abort = Arc::clone(&self.aborted);
        let writer_abort = Arc::clone(&self.aborted);
        let rows = self.rows.clone();

        let written = futures::stream::once(async move {
            let source_error = Arc::new(Mutex::new(None));
            let batches = Box::pin(
                input
                    .execute(partition, context)?
                    .map(move |item| {
                        if item.is_err() {
                            raise_abort.store(true, Ordering::SeqCst);
                        }
                        item
                    })
                    .take_while(move |item| {
                        futures::future::ready(
                            item.is_err() || !observe_abort.load(Ordering::SeqCst),
                        )
                    })
                    .scan(
                        (rows.closes_files_on_failure(), Arc::clone(&source_error)),
                        |(close, source_error), item| {
                            futures::future::ready(end_at_error(*close, source_error, item))
                        },
                    ),
            );
            let files = write_partition_rows(&table, batches, one_writer, &rows)
                .await
                .inspect_err(|_| writer_abort.store(true, Ordering::SeqCst))?;
            let count = files.len() as u64;
            collected
                .lock()
                .map_err(|_| poisoned_collector())?
                .insert(partition, files);
            if let Some(error) = take_error(&source_error) {
                return Err(error);
            }
            RecordBatch::try_new(
                result_schema,
                vec![Arc::new(UInt64Array::from(vec![count]))],
            )
            .map_err(DataFusionError::from)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.result_schema),
            written.boxed(),
        )))
    }
}

async fn write_partition_rows<S>(
    table: &Table,
    batches: S,
    one_writer: WriteConcurrency,
    rows: &PartitionRows,
) -> Result<Vec<DataFile>>
where
    S: Stream<Item = Result<RecordBatch>> + Unpin,
{
    match rows {
        PartitionRows::RowLevel {
            write_schema,
            staging,
        } => {
            write_new_data_files_from_stream_with(table, write_schema, batches, one_writer, staging)
                .await
        }
        PartitionRows::Append { case_insensitive }
            if table.metadata().default_partition_spec().is_unpartitioned() =>
        {
            write_data_files_from_stream_with_concurrency(
                table,
                batches,
                one_writer,
                *case_insensitive,
            )
            .await
        }
        PartitionRows::Append { case_insensitive } => {
            write_partitioned_data_files_from_stream_with_concurrency(
                table,
                batches,
                one_writer,
                *case_insensitive,
            )
            .await
        }
    }
}

/// # Errors
/// Returns the plan's execution error; every data file the attempt created is deleted first.
pub async fn write_data_files_from_plan(
    table: &Table,
    input: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    concurrency: WriteConcurrency,
    case_insensitive: bool,
) -> Result<Vec<DataFile>> {
    let inputs = input.output_partitioning().partition_count().max(1);
    let single = concurrency.max_concurrent_files <= 1;
    let (input, writers) = if single && inputs > 1 {
        (
            Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>,
            1,
        )
    } else if single {
        (input, 1)
    } else {
        (input, inputs)
    };
    let input = hash_distribution(table, input, writers)?;
    let fresh = table.metadata().current_snapshot().is_none();
    let rows = PartitionRows::Append { case_insensitive };
    let files = run_partition_writes(table, input, writers, rows, context, fresh).await?;
    Ok(stable_commit_order(files))
}

pub(crate) async fn write_row_level_files_from_plan(
    table: &Table,
    input: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    write_schema: &SchemaRef,
    staging: &WriterStagingOverrides,
) -> Result<Vec<DataFile>> {
    let writers = input.output_partitioning().partition_count();
    let rows = PartitionRows::RowLevel {
        write_schema: Arc::clone(write_schema),
        staging: staging.clone(),
    };
    let files = run_partition_writes(table, input, writers, rows, context, false).await?;
    Ok(ascending_partition_order(files))
}

async fn run_partition_writes(
    table: &Table,
    input: Arc<dyn ExecutionPlan>,
    writers: usize,
    rows: PartitionRows,
    context: Arc<TaskContext>,
    fresh: bool,
) -> Result<Vec<DataFile>> {
    let collected: FileCollector = Arc::new(Mutex::new(BTreeMap::new()));
    let exec = Arc::new(IcebergPartitionWriteExec::new(
        table.clone(),
        input,
        writers,
        Arc::clone(&collected),
        rows,
    ));

    let data_root = data_root(table);
    let before = if fresh {
        list_data_files(table, &data_root).await
    } else {
        HashSet::new()
    };

    let mut results = execute_stream(exec, context)?;
    let mut first_error: Option<DataFusionError> = None;
    while let Some(item) = results.next().await {
        if let Err(error) = item
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    let files = drain_collected(&collected)?;
    match first_error {
        None => Ok(files),
        Some(error) => {
            delete_attempt_files(table, &data_root, fresh, &before, &files).await;
            Err(error)
        }
    }
}

fn result_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![Field::new(
        WRITTEN_FILES_COL_NAME,
        DataType::UInt64,
        false,
    )]))
}

fn poisoned_collector() -> DataFusionError {
    DataFusionError::Execution("the Iceberg write file collector lock was poisoned".into())
}

fn drain_collected(collected: &FileCollector) -> Result<Vec<DataFile>> {
    let mut guard = collected.lock().map_err(|_| poisoned_collector())?;
    let mut files = Vec::new();
    for (_, part) in std::mem::take(&mut *guard) {
        files.extend(part);
    }
    Ok(files)
}

fn data_root(table: &Table) -> String {
    format!(
        "{}/data/",
        table.metadata().location().trim_end_matches('/')
    )
}

async fn list_data_files(table: &Table, data_root: &str) -> HashSet<String> {
    match table.file_io().list(data_root).await {
        Ok(entries) => entries.into_iter().map(|entry| entry.location).collect(),
        Err(error) => {
            tracing::warn!(
                prefix = %data_root,
                error = %error,
                "could not census the table's data files before a partition write; a failed \
                 attempt will only be able to delete the files its writers completed"
            );
            HashSet::new()
        }
    }
}

async fn delete_attempt_files(
    table: &Table,
    data_root: &str,
    fresh: bool,
    before: &HashSet<String>,
    completed: &[DataFile],
) {
    let mut doomed: Vec<String> = completed
        .iter()
        .map(|file| file.file_path().to_string())
        .collect();
    if fresh {
        for path in list_data_files(table, data_root).await {
            if !before.contains(&path) && !doomed.contains(&path) {
                doomed.push(path);
            }
        }
    }
    let file_io = table.file_io();
    for path in doomed {
        if let Err(error) = file_io.delete(&path).await {
            tracing::warn!(
                path = %path,
                error = %error,
                "failed to delete a data file after a failed partition write"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::{Field as ArrowField, Schema as ArrowSchema};
    use datafusion::execution::TaskContext;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
    use tempfile::TempDir;

    use super::*;

    const BLOCKING_WRITE_MS: u64 = 120;
    const LATE_FAILURE_MS: u64 = 400;
    const ROLL_ROWS: usize = 4000;
    const SMALL_TARGET_FILE_BYTES: &str = "65536";

    struct SlowPartitionedExec {
        schema: SchemaRef,
        rows_per_partition: usize,
        blocking_delay: Duration,
        fail_partition: Option<usize>,
        rolls_before_failure: usize,
        interloper: Option<String>,
        plan_properties: Arc<PlanProperties>,
    }

    impl SlowPartitionedExec {
        fn new(
            partitions: usize,
            rows_per_partition: usize,
            blocking_delay: Duration,
            fail_partition: Option<usize>,
            rolls_before_failure: usize,
        ) -> Self {
            Self::with_interloper(
                partitions,
                rows_per_partition,
                blocking_delay,
                fail_partition,
                rolls_before_failure,
                None,
            )
        }

        fn with_interloper(
            partitions: usize,
            rows_per_partition: usize,
            blocking_delay: Duration,
            fail_partition: Option<usize>,
            rolls_before_failure: usize,
            interloper: Option<String>,
        ) -> Self {
            let schema = source_schema();
            let plan_properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                schema,
                rows_per_partition,
                blocking_delay,
                fail_partition,
                rolls_before_failure,
                interloper,
                plan_properties,
            }
        }
    }

    impl Debug for SlowPartitionedExec {
        fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            formatter.debug_struct("SlowPartitionedExec").finish()
        }
    }

    impl DisplayAs for SlowPartitionedExec {
        fn fmt_as(&self, _f: DisplayFormatType, formatter: &mut Formatter) -> std::fmt::Result {
            write!(formatter, "SlowPartitionedExec")
        }
    }

    impl ExecutionPlan for SlowPartitionedExec {
        fn name(&self) -> &'static str {
            "SlowPartitionedExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.plan_properties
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

        fn execute(
            &self,
            partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let schema = Arc::clone(&self.schema);
            let emitted = Arc::clone(&self.schema);
            let rows = self.rows_per_partition * (partition + 1);
            let delay = self.blocking_delay;
            let offset = i32::try_from(partition * 1000).expect("row offset fits i32");

            if self.fail_partition == Some(partition) {
                let rolled = self.rolls_before_failure;
                let wide = Arc::clone(&self.schema);
                let written = futures::stream::iter(0..rolled).map(move |roll| {
                    let ids = (0..ROLL_ROWS)
                        .map(|row| {
                            offset
                                + i32::try_from(roll * ROLL_ROWS + row).expect("roll row fits i32")
                        })
                        .collect::<Vec<_>>();
                    let labels = ids
                        .iter()
                        .map(|id| Some(format!("r{id}{}", "p".repeat(64))))
                        .collect::<Vec<_>>();
                    RecordBatch::try_new(
                        Arc::clone(&wide),
                        vec![
                            Arc::new(Int32Array::from(ids)),
                            Arc::new(StringArray::from(labels)),
                        ],
                    )
                    .map_err(DataFusionError::from)
                });
                let interloper = self.interloper.clone();
                let late = futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(LATE_FAILURE_MS)).await;
                    if let Some(path) = interloper {
                        std::fs::write(&path, b"another writer's file").expect("interloper write");
                    }
                    Err(DataFusionError::Execution(
                        "injected partition source failure".into(),
                    ))
                });
                return Ok(Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    written.chain(late).boxed(),
                )));
            }

            let batch = futures::stream::once(async move {
                std::thread::sleep(delay);
                let ids = (0..rows)
                    .map(|row| offset + i32::try_from(row).expect("row fits i32"))
                    .collect::<Vec<_>>();
                let labels = ids
                    .iter()
                    .map(|id| Some(format!("r{id}")))
                    .collect::<Vec<_>>();
                RecordBatch::try_new(
                    emitted,
                    vec![
                        Arc::new(Int32Array::from(ids)),
                        Arc::new(StringArray::from(labels)),
                    ],
                )
                .map_err(DataFusionError::from)
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                batch.boxed(),
            )))
        }
    }

    fn source_schema() -> SchemaRef {
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("label", DataType::Utf8, true),
        ]))
    }

    async fn memory_catalog(warehouse: &TempDir) -> Arc<dyn Catalog> {
        let path = warehouse
            .path()
            .to_str()
            .expect("utf-8 warehouse path")
            .to_string();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "mem",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]),
            )
            .await
            .expect("memory catalog");
        Arc::new(catalog)
    }

    async fn create_table(catalog: &Arc<dyn Catalog>, name: &str) -> Table {
        create_table_with(catalog, name, HashMap::new()).await
    }

    async fn create_table_with(
        catalog: &Arc<dyn Catalog>,
        name: &str,
        properties: HashMap<String, String>,
    ) -> Table {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "label", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema");
        let namespace = NamespaceIdent::new("ns".into());
        let _ = catalog.create_namespace(&namespace, HashMap::new()).await;
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(schema)
            .properties(properties)
            .build();
        catalog
            .create_table(&namespace, creation)
            .await
            .expect("create table");
        catalog
            .load_table(&TableIdent::new(namespace, name.into()))
            .await
            .expect("load table")
    }

    fn warehouse_data_files(warehouse: &TempDir) -> Vec<std::path::PathBuf> {
        fn walk(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, found);
                } else if path.extension().is_some_and(|ext| ext == "parquet") {
                    found.push(path);
                }
            }
        }
        let mut found = Vec::new();
        walk(warehouse.path(), &mut found);
        found.sort();
        found
    }

    async fn parallel_write(
        catalog: &Arc<dyn Catalog>,
        name: &str,
        delay: Duration,
    ) -> Vec<DataFile> {
        let table = create_table(catalog, name).await;
        let input = Arc::new(SlowPartitionedExec::new(4, 8, delay, None, 0));
        write_data_files_from_plan(
            &table,
            input,
            Arc::new(TaskContext::default()),
            WriteConcurrency::new(4).expect("concurrency"),
            true,
        )
        .await
        .expect("write succeeds")
    }

    async fn one_task_write(
        catalog: &Arc<dyn Catalog>,
        name: &str,
        delay: Duration,
    ) -> Vec<DataFile> {
        let table = create_table(catalog, name).await;
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(SlowPartitionedExec::new(4, 8, delay, None, 0));
        let context = Arc::new(TaskContext::default());
        let one_writer = WriteConcurrency::new(1).expect("concurrency");
        let mut files = Vec::new();
        for partition in 0..4 {
            let stream = input
                .execute(partition, Arc::clone(&context))
                .expect("execute");
            files.extend(
                write_data_files_from_stream_with_concurrency(&table, stream, one_writer, true)
                    .await
                    .expect("serial write succeeds"),
            );
        }
        files
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_input_partition_gets_its_own_writer_and_data_file() {
        let warehouse = TempDir::new().expect("warehouse");
        let catalog = memory_catalog(&warehouse).await;
        let delay = Duration::from_millis(BLOCKING_WRITE_MS);

        let node = parallel_write(&catalog, "node", delay).await;
        let one_task = one_task_write(&catalog, "onetask", delay).await;

        assert_eq!(node.len(), 4, "one data file per DataFusion partition");
        assert_eq!(
            node.iter().map(DataFile::record_count).collect::<Vec<_>>(),
            vec![8, 16, 24, 32],
            "each writer holds exactly its own partition's rows, and the files come back in \
             content order — here the partitions' row ranges ascend with the partition index"
        );
        assert_eq!(
            one_task
                .iter()
                .map(DataFile::record_count)
                .collect::<Vec<_>>(),
            node.iter().map(DataFile::record_count).collect::<Vec<_>>(),
            "the one-task drive answers the same, only in one task"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn partition_order_of_the_returned_files_is_deterministic() {
        let warehouse = TempDir::new().expect("warehouse");
        let catalog = memory_catalog(&warehouse).await;
        let mut runs = Vec::new();
        for run in 0..3 {
            let table = create_table(&catalog, &format!("determinism{run}")).await;
            let input = Arc::new(SlowPartitionedExec::new(4, 5, Duration::ZERO, None, 0));
            let files = write_data_files_from_plan(
                &table,
                input,
                Arc::new(TaskContext::default()),
                WriteConcurrency::new(4).expect("concurrency"),
                true,
            )
            .await
            .expect("write succeeds");
            runs.push(files.iter().map(DataFile::record_count).collect::<Vec<_>>());
        }
        assert_eq!(runs[0], runs[1]);
        assert_eq!(runs[1], runs[2]);
        assert_eq!(
            runs[0],
            vec![5, 10, 15, 20],
            "the files come back in writer-index order, not completion order"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_write_into_a_committed_table_sweeps_only_its_own_files() {
        let warehouse = TempDir::new().expect("warehouse");
        let catalog = memory_catalog(&warehouse).await;
        let table = create_table_with(
            &catalog,
            "committed",
            HashMap::from([(
                "write.target-file-size-bytes".to_string(),
                SMALL_TARGET_FILE_BYTES.to_string(),
            )]),
        )
        .await;
        let seeded = write_data_files_from_plan(
            &table,
            Arc::new(SlowPartitionedExec::new(2, 4, Duration::ZERO, None, 0)),
            Arc::new(TaskContext::default()),
            WriteConcurrency::new(4).expect("concurrency"),
            true,
        )
        .await
        .expect("seed write succeeds");
        let table = crate::write::append::commit_append(&catalog, &table, seeded)
            .await
            .expect("seed commit");
        let live = warehouse_data_files(&warehouse);
        assert!(!live.is_empty(), "the seeded commit left data files");

        let interloper = live[0]
            .parent()
            .expect("data directory")
            .join("another-writer-00000.parquet");
        let error = write_data_files_from_plan(
            &table,
            Arc::new(SlowPartitionedExec::with_interloper(
                4,
                6,
                Duration::ZERO,
                Some(2),
                6,
                Some(interloper.to_string_lossy().into_owned()),
            )),
            Arc::new(TaskContext::default()),
            WriteConcurrency::new(4).expect("concurrency"),
            true,
        )
        .await
        .expect_err("the injected partition failure must surface");
        assert!(
            error
                .to_string()
                .contains("injected partition source failure")
        );
        let after = warehouse_data_files(&warehouse);
        for path in &live {
            assert!(
                after.contains(path),
                "the committed table's own data file was swept: {path:?}"
            );
        }
        assert!(
            after.contains(&interloper),
            "a file another writer added during the attempt was swept: {interloper:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_partition_deletes_every_completed_data_file() {
        let warehouse = TempDir::new().expect("warehouse");
        let catalog = memory_catalog(&warehouse).await;
        let table = create_table_with(
            &catalog,
            "abort",
            HashMap::from([(
                "write.target-file-size-bytes".to_string(),
                SMALL_TARGET_FILE_BYTES.to_string(),
            )]),
        )
        .await;
        let input = Arc::new(SlowPartitionedExec::new(4, 6, Duration::ZERO, Some(2), 6));
        let error = write_data_files_from_plan(
            &table,
            input,
            Arc::new(TaskContext::default()),
            WriteConcurrency::new(4).expect("concurrency"),
            true,
        )
        .await
        .expect_err("the injected partition failure must surface");
        assert!(
            error
                .to_string()
                .contains("injected partition source failure"),
            "the source root cause must surface, got: {error}"
        );
        assert!(
            warehouse_data_files(&warehouse).is_empty(),
            "a failed write leaves no data file behind: {:?}",
            warehouse_data_files(&warehouse)
        );
    }
}
