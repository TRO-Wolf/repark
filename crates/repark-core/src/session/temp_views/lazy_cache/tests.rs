use super::super::super::*;
use crate::CacheLevel;
use arrow::array::{Array, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

fn source(session: &ReparkSession, name: &str, rows: i32) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from((0..rows).collect::<Vec<i32>>()))],
    )
    .expect("source fixture batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("source fixture table");
    session
        .context()
        .register_table(
            session.temp_view_ref(name).expect("source ref"),
            Arc::new(table),
        )
        .expect("source registers");
}

async fn lineage(session: &ReparkSession, name: &str) -> DataFrame {
    session
        .context()
        .table(session.temp_view_ref(name).expect("lineage ref"))
        .await
        .expect("lineage frame")
}

async fn filled(session: &ReparkSession, name: &str) -> Option<bool> {
    session
        .lazy_cache_filled(name)
        .await
        .expect("fill state reads")
}

async fn lazy(session: &ReparkSession, budgets: (Option<u64>, Option<u64>)) -> DataFrame {
    source(session, "src", 64);
    let frame = lineage(session, "src").await;
    session
        .register_lazy_cache_view(
            "__repark_cache_t",
            frame,
            budgets,
            None,
            None,
            CacheLevel::Query,
        )
        .await
        .expect("lazy cache registers");
    assert_eq!(filled(session, "__repark_cache_t").await, Some(false));
    lineage(session, "__repark_cache_t").await
}

#[tokio::test]
async fn planning_and_explain_fill_nothing_and_the_first_execution_fills() {
    let session = ReparkSession::new().unwrap();
    let frame = lazy(&session, (None, None)).await;
    let physical = frame.clone().create_physical_plan().await.expect("plans");
    drop(physical);
    let explained = frame
        .clone()
        .explain(false, false)
        .expect("explain frame")
        .collect()
        .await
        .expect("explain runs");
    assert!(!explained.is_empty());
    assert_eq!(filled(&session, "__repark_cache_t").await, Some(false));
    assert_eq!(frame.clone().count().await.expect("count"), 64);
    assert_eq!(filled(&session, "__repark_cache_t").await, Some(true));
    let rows: usize = frame
        .collect()
        .await
        .expect("collect")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 64);
}

#[tokio::test]
async fn a_refused_fill_keeps_nothing_and_the_next_use_retries() {
    let session = ReparkSession::new().unwrap();
    let frame = lazy(&session, (Some(1), None)).await;
    for _ in 0..2 {
        let error = frame.clone().count().await.expect_err("over the budget");
        let message = engine_err(error).to_string();
        assert!(
            message.contains("repark config error: cache materialize size"),
            "{message}"
        );
        assert!(message.contains("repark.cache.max_bytes=1"), "{message}");
        assert_eq!(filled(&session, "__repark_cache_t").await, Some(false));
    }
    assert_eq!(session.retained_cache_bytes().await.unwrap(), 0);
}

#[tokio::test]
async fn two_concurrent_first_uses_fill_once() {
    let session = ReparkSession::new().unwrap();
    let frame = lazy(&session, (None, None)).await;
    let (first, second) = tokio::join!(frame.clone().collect(), frame.clone().collect());
    let (first, second) = (first.expect("first"), second.expect("second"));
    let pointer = |batches: &[RecordBatch]| batches[0].column(0).to_data().buffers()[0].as_ptr();
    assert_eq!(pointer(&first), pointer(&second));
    assert_eq!(filled(&session, "__repark_cache_t").await, Some(true));
    let again = frame.collect().await.expect("third");
    assert_eq!(pointer(&first), pointer(&again));
}

#[tokio::test]
async fn the_retained_total_counts_a_filled_table() {
    let session = ReparkSession::new().unwrap();
    let frame = lazy(&session, (None, None)).await;
    assert_eq!(session.retained_cache_bytes().await.unwrap(), 0);
    frame.count().await.expect("fills");
    assert!(session.retained_cache_bytes().await.unwrap() > 0);
}

#[tokio::test]
async fn a_released_table_passes_through_and_keeps_nothing() {
    let session = ReparkSession::new().unwrap();
    let frame = lazy(&session, (None, None)).await;
    assert_eq!(frame.clone().count().await.expect("fills"), 64);
    let source = session.temp_view_ref("src").expect("source ref");
    session
        .context()
        .sql(&format!("INSERT INTO {source} VALUES (64)"))
        .await
        .expect("insert plans")
        .collect()
        .await
        .expect("insert runs");
    assert_eq!(frame.clone().count().await.expect("serves the fill"), 64);
    assert!(
        session
            .release_lazy_cache("__repark_cache_t")
            .await
            .expect("releases")
    );
    assert_eq!(filled(&session, "__repark_cache_t").await, Some(false));
    assert_eq!(frame.clone().count().await.expect("passes through"), 65);
    assert_eq!(filled(&session, "__repark_cache_t").await, Some(false));
    assert_eq!(session.retained_cache_bytes().await.unwrap(), 0);
    assert!(!session.release_lazy_cache("src").await.expect("not lazy"));
}

#[tokio::test]
async fn a_limited_read_fills_the_whole_table() {
    let session = ReparkSession::new().unwrap();
    let frame = lazy(&session, (None, None)).await;
    let first = frame
        .clone()
        .limit(0, Some(1))
        .expect("limit")
        .collect()
        .await
        .expect("limit runs");
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(filled(&session, "__repark_cache_t").await, Some(true));
    assert_eq!(frame.count().await.expect("count"), 64);
}

#[tokio::test]
async fn the_session_frees_with_a_filled_table_registered() {
    let session = ReparkSession::new().unwrap();
    let weak = Arc::downgrade(&session.context().state_ref());
    let frame = lazy(&session, (None, None)).await;
    frame.clone().count().await.expect("fills");
    drop(frame);
    drop(session);
    assert!(weak.upgrade().is_none());
}

#[derive(Debug)]
struct Staggered {
    schema: arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl datafusion::physical_plan::DisplayAs for Staggered {
    fn fmt_as(
        &self,
        _: datafusion::physical_plan::DisplayFormatType,
        formatter: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(formatter, "Staggered")
    }
}

impl ExecutionPlan for Staggered {
    fn name(&self) -> &'static str {
        "Staggered"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _: Arc<TaskContext>,
    ) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        let batch = self.batches[partition].clone();
        let later = self.batches.len() - partition;
        let wait = std::time::Duration::from_millis(u64::try_from(later * 40).unwrap_or(0));
        let stream = futures::stream::once(async move {
            tokio::time::sleep(wait).await;
            Ok(batch)
        });
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            ),
        ))
    }
}

#[derive(Debug)]
struct StaggeredTable {
    schema: arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for StaggeredTable {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        _: &[datafusion::logical_expr::Expr],
        _: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let columns: Vec<usize> = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&columns)?);
        let batches = self
            .batches
            .iter()
            .map(|batch| batch.project(&columns))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let properties = datafusion::physical_plan::PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(batches.len()),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        );
        Ok(Arc::new(Staggered {
            schema,
            batches,
            properties: Arc::new(properties),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cache_holds_its_rows_in_the_order_of_its_input_partitions() {
    let session = ReparkSession::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batches = (0..4)
        .map(|part| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(
                    (part * 10..part * 10 + 10).collect::<Vec<i32>>(),
                ))],
            )
            .expect("staggered fixture batch")
        })
        .collect();
    session
        .context()
        .register_table(
            session.temp_view_ref("staggered").expect("staggered ref"),
            Arc::new(StaggeredTable { schema, batches }),
        )
        .expect("staggered registers");
    let frame = lineage(&session, "staggered").await;
    let physical = frame.clone().create_physical_plan().await.expect("plans");
    assert_eq!(
        physical.output_partitioning().partition_count(),
        4,
        "the frame reads four partitions, the last of which finishes first"
    );
    session
        .register_lazy_cache_view(
            "__repark_cache_s",
            frame,
            (None, None),
            None,
            None,
            CacheLevel::Query,
        )
        .await
        .expect("lazy cache registers");
    let cached = lineage(&session, "__repark_cache_s").await;
    for read in 0..2 {
        let ids: Vec<i32> = cached
            .clone()
            .collect()
            .await
            .expect("the cache reads")
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id is Int32")
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(
            ids,
            (0..40).collect::<Vec<i32>>(),
            "read {read}: the cache hands its rows in the order of its input's partitions"
        );
    }
}

#[derive(Debug)]
struct StealWatch {
    batches: Vec<RecordBatch>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
    seen: Arc<std::sync::Mutex<Vec<bool>>>,
}

impl datafusion::physical_plan::DisplayAs for StealWatch {
    fn fmt_as(
        &self,
        _: datafusion::physical_plan::DisplayFormatType,
        formatter: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(formatter, "StealWatch")
    }
}

impl ExecutionPlan for StealWatch {
    fn name(&self) -> &'static str {
        "StealWatch"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        self.seen.lock().expect("the watch records").push(
            context
                .session_config()
                .options()
                .execution
                .enable_file_stream_work_stealing,
        );
        let batch = self.batches[partition].clone();
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                batch.schema(),
                futures::stream::iter([Ok(batch)]),
            ),
        ))
    }
}

#[derive(Debug)]
struct StealWatchTable {
    schema: arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
    seen: Arc<std::sync::Mutex<Vec<bool>>>,
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for StealWatchTable {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn datafusion::catalog::Session,
        _: Option<&Vec<usize>>,
        _: &[datafusion::logical_expr::Expr],
        _: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let properties = datafusion::physical_plan::PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&self.schema)),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(self.batches.len()),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        );
        Ok(Arc::new(StealWatch {
            batches: self.batches.clone(),
            properties: Arc::new(properties),
            seen: Arc::clone(&self.seen),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fill_reads_every_partition_with_file_work_stealing_off() {
    let session = ReparkSession::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batches = (0..4)
        .map(|part| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(
                    (part * 10..part * 10 + 10).collect::<Vec<i32>>(),
                ))],
            )
            .expect("watched fixture batch")
        })
        .collect();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    session
        .context()
        .register_table(
            session.temp_view_ref("watched").expect("watched ref"),
            Arc::new(StealWatchTable {
                schema,
                batches,
                seen: Arc::clone(&seen),
            }),
        )
        .expect("watched registers");
    let frame = lineage(&session, "watched").await;
    frame.clone().collect().await.expect("the frame reads");
    assert_eq!(
        std::mem::take(&mut *seen.lock().expect("the watch reads")),
        vec![true; 4],
        "a read of the session keeps file work stealing on"
    );
    session
        .register_lazy_cache_view(
            "__repark_cache_w",
            frame,
            (None, None),
            None,
            None,
            CacheLevel::Query,
        )
        .await
        .expect("lazy cache registers");
    lineage(&session, "__repark_cache_w")
        .await
        .collect()
        .await
        .expect("the cache reads");
    assert_eq!(
        std::mem::take(&mut *seen.lock().expect("the watch reads")),
        vec![false; 4],
        "the fill reads each of its four partitions with file work stealing off"
    );
}
