use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::StreamExt;
use iceberg::spec::DataFile;
use iceberg_datafusion::IcebergCatalogProvider;

use super::row_level::{RowLevelWrite, rows_in_memory};
use super::row_level_tests::{PLAIN, arrow_schema, batch, fixture, seeded, session, unchanged};
use super::write_options::WriterStagingOverrides;

struct Gate {
    arrived: Mutex<usize>,
    all: Condvar,
    expected: usize,
}

impl Gate {
    fn pass(&self) -> Result<()> {
        let mut arrived = self.arrived.lock().expect("gate");
        *arrived += 1;
        self.all.notify_all();
        let (arrived, waited) = self
            .all
            .wait_timeout_while(arrived, Duration::from_secs(10), |arrived| {
                *arrived < self.expected
            })
            .expect("gate");
        if waited.timed_out() {
            return Err(DataFusionError::Execution(format!(
                "only {arrived} of {} partitions ran at once",
                self.expected
            )));
        }
        Ok(())
    }
}

#[derive(Clone)]
enum Behaviour {
    Gated(Arc<Gate>),
    FailsLate,
    NeverEnds(Arc<AtomicUsize>),
    Rows,
}

struct ScriptedRows {
    schema: SchemaRef,
    rows: RecordBatch,
    behaviour: Behaviour,
}

impl std::fmt::Debug for ScriptedRows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ScriptedRows")
    }
}

struct OnDrop(Arc<AtomicUsize>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl PartitionStream for ScriptedRows {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rows = self.rows.clone();
        let stream = match self.behaviour.clone() {
            Behaviour::Rows => futures::stream::iter([Ok(rows)]).boxed(),
            Behaviour::Gated(gate) => futures::stream::once(async move {
                gate.pass()?;
                Ok(rows)
            })
            .boxed(),
            Behaviour::FailsLate => futures::stream::iter([Ok(rows)])
                .chain(futures::stream::once(async {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    Err(DataFusionError::Execution("the source failed".into()))
                }))
                .boxed(),
            Behaviour::NeverEnds(dropped) => {
                let guard = OnDrop(dropped);
                futures::stream::iter([Ok(rows)])
                    .chain(futures::stream::once(async move {
                        let _guard = guard;
                        futures::future::pending::<Result<RecordBatch>>().await
                    }))
                    .boxed()
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ))
    }
}

fn scripted(behaviours: Vec<Behaviour>) -> Arc<dyn ExecutionPlan> {
    let streams = behaviours
        .into_iter()
        .zip(0..)
        .map(|(behaviour, index): (Behaviour, i32)| {
            Arc::new(ScriptedRows {
                schema: arrow_schema(),
                rows: batch(&[index, index + 10], "s", |_| 0),
                behaviour,
            }) as Arc<dyn PartitionStream>
        })
        .collect();
    Arc::new(
        StreamingTableExec::try_new(arrow_schema(), streams, None, vec![], false, None)
            .expect("scripted plan"),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_rewritten_file_group_runs_at_the_same_time() {
    let table = fixture(PLAIN).await;
    let loaded = table.table().await;
    let staging = WriterStagingOverrides::none();
    let schema = arrow_schema();
    let ctx = session(8, 4);
    let write = RowLevelWrite::new(&ctx, &loaded, &schema, &staging);
    let gate = || {
        Behaviour::Gated(Arc::new(Gate {
            arrived: Mutex::new(0),
            all: Condvar::new(),
            expected: 4,
        }))
    };
    let shared = gate();
    let files = write
        .write_rewritten_files(scripted(vec![shared; 4]), false)
        .await
        .expect("four partitions at once");
    assert_eq!(files.len(), 4);
    let shared = gate();
    let files = write
        .write_rows(vec![scripted(vec![shared; 4])], 4)
        .await
        .expect("four writers at once");
    assert_eq!(
        files.iter().map(DataFile::record_count).collect::<Vec<_>>(),
        vec![2; 4]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_rows_are_dealt_to_the_writers_in_order_whatever_partition_they_come_from() {
    let table = fixture(PLAIN).await;
    let loaded = table.table().await;
    let staging = WriterStagingOverrides::none();
    let schema = arrow_schema();
    let ctx = session(8, 4);
    let write = RowLevelWrite::new(&ctx, &loaded, &schema, &staging);
    let one_batch_in = |partition: usize| {
        let mut parts = vec![Vec::new(); 8];
        parts[partition].push(batch(&[700, 701, 702], "n", |_| 0));
        MemorySourceConfig::try_new_exec(&parts, arrow_schema(), None).expect("source")
    };
    for partition in 0..8 {
        let updated = rows_in_memory(vec![batch(&[1], "u", |_| 0)]).expect("updated rows");
        let mut inputs: Vec<Arc<dyn ExecutionPlan>> = updated.into_iter().collect();
        inputs.push(one_batch_in(partition));
        let files = write.write_new_rows(inputs).await.expect("new rows");
        assert_eq!(
            files.iter().map(DataFile::record_count).collect::<Vec<_>>(),
            vec![1, 3],
            "{partition}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_session_limit_of_one_writer_limits_a_planned_statement() {
    for (writers, expected) in [(1, 1), (2, 6), (4, 6)] {
        let table = fixture(PLAIN).await;
        let ctx = session(8, writers);
        let provider = IcebergCatalogProvider::try_new(Arc::clone(&table.catalog))
            .await
            .expect("provider");
        ctx.register_catalog("ice", Arc::new(provider));
        ctx.sql("DELETE FROM ice.sales.t WHERE id % 10 IN (3, 33)")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("DELETE");
        assert_eq!(table.files().await.len(), expected, "{writers} writers");
        assert_eq!(
            table.rows().await,
            seeded(|id| (id % 10 != 3).then(|| unchanged(id)))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_partition_leaves_no_new_file_and_no_snapshot() {
    let table = fixture(PLAIN).await;
    let loaded = table.table().await;
    let before = table.parquet_files();
    let staging = WriterStagingOverrides::none();
    let schema = arrow_schema();
    let ctx = session(8, 4);
    let plan = || {
        scripted(vec![
            Behaviour::Rows,
            Behaviour::FailsLate,
            Behaviour::Rows,
            Behaviour::Rows,
        ])
    };
    for keep_partition in [true, false] {
        let (writing, attempt) = loaded.clone().begin_write().expect("attempt");
        let write = RowLevelWrite::new(&ctx, &writing, &schema, &staging);
        let result = if keep_partition {
            write.write_rewritten_files(plan(), false).await
        } else {
            write.write_rows(vec![plan()], 4).await
        };
        let error = attempt
            .finish(result)
            .await
            .expect_err("the failure surfaces");
        assert!(error.to_string().contains("the source failed"), "{error}");
        assert_eq!(table.parquet_files(), before);
    }
    assert_eq!(table.snapshots().await, 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_a_rewrite_stops_every_partition_and_commits_nothing() {
    let table = fixture(PLAIN).await;
    let loaded = table.table().await;
    let staging = WriterStagingOverrides::none();
    let schema = arrow_schema();
    let ctx = session(8, 4);
    let before = table.parquet_files();
    let dropped = Arc::new(AtomicUsize::new(0));
    let plan = scripted(vec![Behaviour::NeverEnds(Arc::clone(&dropped)); 4]);
    let cancelled = tokio::time::timeout(Duration::from_millis(300), async {
        let (writing, attempt) = loaded.clone().begin_write().expect("attempt");
        let written = RowLevelWrite::new(&ctx, &writing, &schema, &staging)
            .write_rewritten_files(plan, false)
            .await;
        attempt.finish(written).await
    })
    .await;
    assert!(cancelled.is_err(), "the rewrite was still running");
    for _ in 0..200 {
        if dropped.load(Ordering::SeqCst) == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(dropped.load(Ordering::SeqCst), 4);
    assert_eq!(table.parquet_files(), before);
    assert_eq!(table.snapshots().await, 6);
    assert_eq!(table.rows().await, seeded(|id| Some(unchanged(id))));
}
