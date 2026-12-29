use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::{TableType, ViewTable};
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect};
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use super::second_pass::{created, planned, run};
use crate::ReparkSession;

const FILES: i64 = 4;
const ROWS: i64 = 40_000;

const READS: [(&str, &str, bool); 4] = [
    (
        "an unordered window",
        "SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l, \
         nth_value(id, 1000) OVER () AS n FROM SRC",
        true,
    ),
    ("a plain read", "SELECT id, k FROM SRC", false),
    (
        "a filtered unordered window",
        "SELECT id, first_value(id) OVER () AS f FROM SRC WHERE k <> 3",
        true,
    ),
    (
        "a grouped count",
        "SELECT k, count(*) AS c FROM SRC GROUP BY k ORDER BY k",
        true,
    ),
];

#[derive(Debug)]
struct PlannedView {
    body: LogicalPlan,
}

#[async_trait]
impl TableProvider for PlannedView {
    fn schema(&self) -> SchemaRef {
        Arc::new(self.body.schema().as_arrow().clone())
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        ViewTable::new(self.body.clone(), None)
            .scan(state, projection, filters, limit)
            .await
            .map(crate::seal_planned)
    }
}

struct Sources {
    session: ReparkSession,
    _files: TempDir,
}

async fn sources() -> Sources {
    let session = ReparkSession::builder()
        .target_partitions(1)
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    let files = tempfile::tempdir().unwrap_or_else(|error| panic!("files: {error}"));
    let root = files.path().join("ice");
    std::fs::create_dir_all(&root).unwrap_or_else(|error| panic!("ice: {error}"));
    session
        .register_memory_catalog("ice", root.to_str().unwrap_or_default())
        .await
        .unwrap_or_else(|error| panic!("ice: {error}"));
    created(&session, &root, "t").await;
    for file in 0..FILES {
        let low = file * ROWS + 1;
        let high = low + ROWS - 1;
        run(
            &session,
            &format!(
                "INSERT INTO ice.db.t SELECT value AS id, CAST(value % 7 AS INT) AS k \
                 FROM generate_series({low}, {high})"
            ),
        )
        .await;
    }
    session
        .context()
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .target_partitions = 16;
    for (name, body) in [
        ("v1", "SELECT * FROM ice.db.t"),
        ("v2", "SELECT * FROM v1"),
        ("vf", "SELECT * FROM ice.db.t WHERE id > 0"),
    ] {
        viewed(session.context(), name, body).await;
    }
    Sources {
        session,
        _files: files,
    }
}

async fn viewed(context: &SessionContext, name: &str, body: &str) {
    let body = context
        .sql(body)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"))
        .logical_plan()
        .clone();
    context
        .register_table(name, Arc::new(PlannedView { body }))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
}

fn shape(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply(|node| {
        found.push(format!(
            "{} over {} partitions",
            node.name(),
            node.output_partitioning().partition_count()
        ));
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap_or_else(|error| panic!("walk: {error}"));
    found
}

async fn answer(
    context: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    ordered: bool,
) -> Vec<String> {
    let mut found = in_order(context, plan).await;
    if !ordered {
        found.sort_unstable();
    }
    found
}

async fn in_order(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
    let batches = collect(plan, context.task_ctx())
        .await
        .unwrap_or_else(|error| panic!("collect: {error}"));
    let mut found = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let values: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| {
                    array_value_to_string(column, row).unwrap_or_else(|error| panic!("{error}"))
                })
                .collect();
            found.push(values.join("|"));
        }
    }
    found
}

#[tokio::test]
async fn a_view_over_an_iceberg_table_hands_its_reader_the_scan_the_direct_read_plans() {
    let sources = sources().await;
    let context = sources.session.context();
    let scan = planned(context, "SELECT id FROM ice.db.t").await;
    assert!(
        shape(&scan).contains(&format!("IcebergTableScan over {FILES} partitions")),
        "the table is read as {FILES} partitions: {:?}",
        shape(&scan)
    );
    for (name, sql, ordered) in READS {
        let direct = planned(context, &sql.replace("SRC", "ice.db.t")).await;
        let rows = answer(context, direct, ordered).await;
        assert!(!rows.is_empty(), "{name}: the direct read has rows");
        for (road, view, filter) in [
            ("a view", "v1", ""),
            ("a view of a view", "v2", ""),
            ("a filtered view", "vf", "id > 0"),
        ] {
            let source = if filter.is_empty() {
                "ice.db.t".to_string()
            } else {
                format!("(SELECT * FROM ice.db.t WHERE {filter}) d")
            };
            let direct = planned(context, &sql.replace("SRC", &source)).await;
            let read = planned(context, &sql.replace("SRC", view)).await;
            assert_eq!(
                shape(&read),
                shape(&direct),
                "{name} through {road} plans what the direct read plans"
            );
            assert_eq!(
                answer(context, read, ordered).await,
                answer(context, direct, ordered).await,
                "{name} through {road} answers the direct read's rows in its order"
            );
        }
    }
}
