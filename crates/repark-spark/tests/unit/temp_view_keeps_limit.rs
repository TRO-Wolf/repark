use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use repark_core::ReparkSession;

use crate::{SparkDialect, SparkExtension};

const MODES: [bool; 2] = [true, false];

fn session(ansi: bool) -> ReparkSession {
    let built = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.ansi.enabled", ansi.to_string())
        .config("spark.sql.session.timeZone", "UTC")
        .config("datafusion.execution.target_partitions", "16")
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let partitions = (1..=16)
        .map(|id| {
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(vec![id]))],
                )
                .unwrap_or_else(|error| panic!("batch: {error}")),
            ]
        })
        .collect::<Vec<_>>();
    let spread = MemTable::try_new(schema, partitions)
        .unwrap_or_else(|error| panic!("a table of sixteen partitions: {error}"));
    built
        .context()
        .register_table("spread", Arc::new(spread))
        .unwrap_or_else(|error| panic!("register: {error}"));
    built
}

fn set_ansi(session: &ReparkSession, enabled: bool) {
    let shared = session.context().state_ref();
    let mut state = shared.write();
    let extensions = &mut state.config_mut().options_mut().extensions;
    extensions
        .get_mut::<repark_functions::ansi::SparkAnsiConfig>()
        .unwrap_or_else(|| panic!("the session carries its ANSI setting"))
        .enabled = enabled;
    extensions.insert(repark_core::spark_nullable::PartitionPruningAnsiConfig { enabled });
}

fn values() -> String {
    let rows = (1..=16)
        .map(|id| format!("({id}, {})", (id * 7) % 5))
        .collect::<Vec<_>>()
        .join(", ");
    format!("VALUES {rows} AS s(id, k)")
}

async fn run(session: &ReparkSession, sql: &str) {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn longs(session: &ReparkSession, sql: &str) -> Vec<Vec<i64>> {
    let batches = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| long_at(column.as_ref(), row))
                    .collect(),
            );
        }
    }
    rows
}

fn long_at(column: &dyn Array, row: usize) -> i64 {
    if let Some(ints) = column.as_any().downcast_ref::<Int32Array>() {
        return i64::from(ints.value(row));
    }
    column.as_any().downcast_ref::<Int64Array>().map_or_else(
        || panic!("an integer column, got {:?}", column.data_type()),
        |longs| longs.value(row),
    )
}

async fn sealed_roots(session: &ReparkSession, sql: &str) -> Vec<String> {
    let plan = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut roots = Vec::new();
    plan.apply(|node| {
        if let Some(inner) = repark_core::sealed_inner(node.as_ref()) {
            roots.push(
                datafusion::physical_plan::displayable(inner.as_ref())
                    .one_line()
                    .to_string(),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
    roots
}

#[tokio::test]
async fn a_sql_view_of_values_counts_its_limit() {
    for ansi in MODES {
        let reader = session(ansi);
        run(
            &reader,
            &format!("CREATE TEMP VIEW v AS SELECT id FROM {} LIMIT 3", values()),
        )
        .await;
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM v").await,
            vec![vec![3]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM (SELECT * FROM v) w").await,
            vec![vec![3]],
            "ansi {ansi}"
        );
    }
}

async fn physical_text(session: &ReparkSession, sql: &str) -> String {
    let plan = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string()
}

#[tokio::test]
async fn a_count_over_a_view_without_a_limit_still_comes_from_statistics() {
    for ansi in MODES {
        let reader = session(ansi);
        run(&reader, "CREATE TEMP VIEW s AS SELECT id FROM spread").await;
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM s").await,
            vec![vec![16]],
            "ansi {ansi}"
        );
        let plan = physical_text(&reader, "SELECT count(*) FROM s").await;
        assert!(
            plan.contains("PlaceholderRowExec") && !plan.contains("AggregateExec"),
            "ansi {ansi}: {plan}"
        );
    }
}

#[tokio::test]
async fn a_sql_view_over_sixteen_partitions_keeps_its_top_three() {
    for ansi in MODES {
        let reader = session(ansi);
        run(
            &reader,
            "CREATE TEMP VIEW t AS SELECT id FROM spread ORDER BY id DESC LIMIT 3",
        )
        .await;
        run(
            &reader,
            "CREATE TEMP VIEW p AS SELECT id FROM spread LIMIT 3",
        )
        .await;
        assert_eq!(
            longs(&reader, "SELECT * FROM t ORDER BY 1").await,
            vec![vec![14], vec![15], vec![16]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM t").await,
            vec![vec![3]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(
                &reader,
                "SELECT count(*) FROM spread s WHERE s.id IN (SELECT id FROM t)"
            )
            .await,
            vec![vec![3]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT * FROM p").await.len(),
            3,
            "ansi {ansi}"
        );
        let roots = sealed_roots(&reader, "SELECT * FROM t ORDER BY 1").await;
        assert!(
            roots
                .iter()
                .any(|root| root.starts_with("SortPreservingMergeExec") && root.contains("fetch=3")),
            "{roots:?}"
        );
    }
}

#[tokio::test]
async fn a_sql_view_made_under_the_other_ansi_mode_keeps_its_limit() {
    for ansi in MODES {
        let reader = session(ansi);
        set_ansi(&reader, !ansi);
        run(
            &reader,
            &format!("CREATE TEMP VIEW v AS SELECT id FROM {} LIMIT 3", values()),
        )
        .await;
        run(
            &reader,
            "CREATE TEMP VIEW t AS SELECT id FROM spread ORDER BY id DESC LIMIT 3",
        )
        .await;
        set_ansi(&reader, ansi);
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM v").await,
            vec![vec![3]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT * FROM t ORDER BY 1").await,
            vec![vec![14], vec![15], vec![16]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT * FROM t WHERE id > 0 ORDER BY 1").await,
            vec![vec![14], vec![15], vec![16]],
            "ansi {ansi}"
        );
    }
}

#[tokio::test]
async fn a_frame_view_read_under_the_other_ansi_mode_keeps_its_limit() {
    for ansi in MODES {
        let reader = session(!ansi);
        let frame = reader
            .sql("SELECT id FROM spread ORDER BY id DESC LIMIT 3")
            .await
            .unwrap_or_else(|error| panic!("frame: {error}"));
        reader
            .create_or_replace_temp_view_from("f", &frame)
            .unwrap_or_else(|error| panic!("frame view: {error}"));
        set_ansi(&reader, ansi);
        assert_eq!(
            longs(&reader, "SELECT * FROM f ORDER BY 1").await,
            vec![vec![14], vec![15], vec![16]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM f").await,
            vec![vec![3]],
            "ansi {ansi}"
        );
    }
}

#[tokio::test]
async fn views_over_the_view_keep_its_limit() {
    for ansi in MODES {
        let reader = session(ansi);
        run(
            &reader,
            "CREATE TEMP VIEW t AS SELECT id FROM spread ORDER BY id DESC LIMIT 3",
        )
        .await;
        run(&reader, "CREATE TEMP VIEW t2 AS SELECT * FROM t").await;
        run(&reader, "CREATE TEMP VIEW t3 AS SELECT * FROM t2").await;
        assert_eq!(
            longs(&reader, "SELECT * FROM t2 ORDER BY 1").await,
            vec![vec![14], vec![15], vec![16]],
            "ansi {ansi}"
        );
        assert_eq!(
            longs(&reader, "SELECT count(*) FROM t3").await,
            vec![vec![3]],
            "ansi {ansi}"
        );
    }
}

async fn read_text(session: &ReparkSession, sql: &str) -> String {
    let plan = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string()
}

#[tokio::test]
async fn a_view_without_a_limit_is_handed_over_unsealed_on_both_roads() {
    for ansi in MODES {
        let reader = session(ansi);
        run(&reader, "CREATE TEMP VIEW s AS SELECT id FROM spread").await;
        set_ansi(&reader, !ansi);
        run(&reader, "CREATE TEMP VIEW o AS SELECT id FROM spread").await;
        set_ansi(&reader, ansi);
        for view in ["s", "o"] {
            let sql = format!("SELECT * FROM {view} WHERE id > 14 ORDER BY 1");
            assert_eq!(
                longs(&reader, &sql).await,
                vec![vec![15], vec![16]],
                "ansi {ansi}"
            );
            assert!(sealed_roots(&reader, &sql).await.is_empty(), "ansi {ansi}");
            assert!(
                !read_text(&reader, &sql).await.contains("SealedPlanExec"),
                "ansi {ansi}"
            );
        }
    }
}

const PINNED_PLAN: &str = "CooperativeExec\n  SealedPlanExec: FilterExec: id@0 > 14\n";

#[tokio::test]
async fn the_plan_of_a_view_with_a_limit_is_pinned_on_both_roads() {
    let reader = session(true);
    let body = "SELECT id FROM spread ORDER BY id DESC LIMIT 3";
    run(&reader, &format!("CREATE TEMP VIEW t AS {body}")).await;
    set_ansi(&reader, false);
    run(&reader, &format!("CREATE TEMP VIEW o AS {body}")).await;
    set_ansi(&reader, true);
    for view in ["t", "o"] {
        let sql = format!("SELECT * FROM {view} WHERE id > 14");
        let text = read_text(&reader, &sql).await;
        assert_eq!(text, PINNED_PLAN, "{view}");
        assert!(!text.contains("\n\n"), "{text}");
        let mut answer = longs(&reader, &sql).await;
        answer.sort();
        assert_eq!(answer, vec![vec![15], vec![16]], "{view}");
    }
}
