use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::datasource::{MemTable, ViewTable, provider_as_source};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent};
use repark_core::ReparkSession;
use repark_core::time_travel::note_pin;
use tempfile::TempDir;

use super::{COLUMNS, Matching, RECREATED, RELATION, SNAPSHOT, replan_difference};
use crate::{SparkDialect, SparkExtension};

struct Bed {
    _warehouse: TempDir,
    session: ReparkSession,
}

impl Bed {
    async fn run(&self, sql: &str) {
        self.session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan {sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("run {sql}: {error}"));
    }

    async fn plan(&self, sql: &str) -> LogicalPlan {
        self.session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("hold {sql}: {error}"))
            .logical_plan()
            .clone()
    }
}

async fn bed() -> Bed {
    let warehouse = TempDir::new().unwrap_or_else(|error| panic!("warehouse: {error}"));
    let root = warehouse
        .path()
        .to_str()
        .unwrap_or_else(|| panic!("utf-8 path"))
        .to_string();
    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), root.clone())]),
            )
            .await
            .unwrap_or_else(|error| panic!("memory catalog: {error}")),
    );
    catalog
        .create_namespace(
            &NamespaceIdent::new("ns".to_string()),
            HashMap::from([("location".to_string(), format!("{root}/ns"))]),
        )
        .await
        .unwrap_or_else(|error| panic!("namespace: {error}"));
    let session = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .build()
        .unwrap_or_else(|error| panic!("session: {error}"));
    session
        .register_iceberg_catalog(
            "c",
            repark_iceberg::catalog::EncryptionGuardCatalog::install(catalog),
        )
        .await
        .unwrap_or_else(|error| panic!("register: {error}"));
    let bed = Bed {
        _warehouse: warehouse,
        session,
    };
    bed.run("CREATE TABLE c.ns.t (n INT, c STRING) USING iceberg")
        .await;
    bed.run("INSERT INTO c.ns.t VALUES (1, 'a'), (2, 'b')")
        .await;
    bed
}

fn memory(names: &[&str], seed: i32) -> Arc<dyn TableProvider> {
    let fields: Vec<Field> = names
        .iter()
        .map(|name| Field::new(*name, DataType::Int32, true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let columns: Vec<ArrayRef> = names
        .iter()
        .map(|_| Arc::new(Int32Array::from(vec![seed])) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
        .unwrap_or_else(|error| panic!("batch: {error}"));
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .unwrap_or_else(|error| panic!("memory table: {error}"));
    Arc::new(table)
}

fn scan(provider: &Arc<dyn TableProvider>) -> LogicalPlan {
    LogicalPlanBuilder::scan("t", provider_as_source(Arc::clone(provider)), None)
        .and_then(LogicalPlanBuilder::build)
        .unwrap_or_else(|error| panic!("scan: {error}"))
}

fn view(plan: LogicalPlan) -> Arc<dyn TableProvider> {
    Arc::new(ViewTable::new(plan, None))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_table_matches_across_a_data_write_and_differs_after_a_recreate() {
    let bed = bed().await;
    let held = bed.plan("SELECT * FROM c.ns.t").await;
    let fresh = bed.plan("SELECT * FROM c.ns.t").await;
    assert_eq!(replan_difference(&held, &fresh, Matching::Ordered), None);
    bed.run("INSERT INTO c.ns.t VALUES (9, 'z')").await;
    let written = bed.plan("SELECT * FROM c.ns.t").await;
    assert_eq!(replan_difference(&held, &written, Matching::Ordered), None);
    bed.run("DROP TABLE c.ns.t").await;
    bed.run("CREATE TABLE c.ns.t (n INT, c STRING) USING iceberg")
        .await;
    let recreated = bed.plan("SELECT * FROM c.ns.t").await;
    assert_eq!(
        replan_difference(&held, &recreated, Matching::Named),
        Some(RECREATED)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_added_column_differs_for_a_writer_and_not_for_a_merge() {
    let bed = bed().await;
    let held = bed.plan("SELECT * FROM c.ns.t").await;
    let named = bed.plan("SELECT n, c FROM c.ns.t").await;
    bed.run("ALTER TABLE c.ns.t ADD COLUMN d INT").await;
    let fresh = bed.plan("SELECT * FROM c.ns.t").await;
    assert_eq!(
        replan_difference(&held, &fresh, Matching::Ordered),
        Some(COLUMNS)
    );
    assert_eq!(
        replan_difference(&held, &fresh, Matching::Named),
        Some(COLUMNS)
    );
    assert_eq!(replan_difference(&held, &fresh, Matching::Merge), None);
    let projected = bed.plan("SELECT n, c FROM c.ns.t").await;
    assert_eq!(
        replan_difference(&named, &projected, Matching::Ordered),
        None
    );
}

#[test]
fn another_relation_under_the_name_differs_and_the_same_one_matches() {
    let held = memory(&["n", "c"], 1);
    let other = memory(&["n", "c"], 2);
    assert_eq!(
        replan_difference(&scan(&held), &scan(&held), Matching::Ordered),
        None
    );
    assert_eq!(
        replan_difference(&scan(&held), &scan(&other), Matching::Ordered),
        Some(RELATION)
    );
}

#[test]
fn column_order_counts_for_a_create_and_not_by_name() {
    let held = memory(&["n", "c"], 1);
    let reordered = LogicalPlanBuilder::from(scan(&held))
        .project(vec![col("c"), col("n")])
        .and_then(LogicalPlanBuilder::build)
        .unwrap_or_else(|error| panic!("project: {error}"));
    let plain = LogicalPlanBuilder::from(scan(&held))
        .project(vec![col("n"), col("c")])
        .and_then(LogicalPlanBuilder::build)
        .unwrap_or_else(|error| panic!("project: {error}"));
    assert_eq!(
        replan_difference(&plain, &reordered, Matching::Ordered),
        Some(COLUMNS)
    );
    assert_eq!(replan_difference(&plain, &reordered, Matching::Named), None);
}

#[test]
fn a_pinned_leaf_compares_by_table_and_snapshot() {
    let held = note_pin(memory(&["n"], 1), 7, 100);
    let same = note_pin(memory(&["n"], 1), 7, 100);
    let moved = note_pin(memory(&["n"], 1), 7, 101);
    assert_eq!(
        replan_difference(&scan(&held), &scan(&same), Matching::Ordered),
        None
    );
    assert_eq!(
        replan_difference(&scan(&held), &scan(&moved), Matching::Ordered),
        Some(SNAPSHOT)
    );
}

#[test]
fn a_view_is_compared_by_its_body_shape_and_leaves() {
    let base = memory(&["n"], 1);
    let other = memory(&["n"], 2);
    let held = view(scan(&base));
    let same = view(scan(&base));
    let replaced = view(scan(&other));
    let filtered = view(
        LogicalPlanBuilder::from(scan(&base))
            .filter(col("n").gt(lit(1)))
            .and_then(LogicalPlanBuilder::build)
            .unwrap_or_else(|error| panic!("filter: {error}")),
    );
    assert_eq!(
        replan_difference(&scan(&held), &scan(&same), Matching::Ordered),
        None
    );
    assert_eq!(
        replan_difference(&scan(&held), &scan(&replaced), Matching::Ordered),
        Some(RELATION)
    );
    assert_eq!(
        replan_difference(&scan(&held), &scan(&filtered), Matching::Ordered),
        Some(RELATION)
    );
}

#[test]
fn a_rebuilt_memory_table_matches_by_its_rows() {
    let held = memory(&["n", "c"], 1);
    let rebuilt = memory(&["n", "c"], 1);
    let other = memory(&["n", "c"], 2);
    assert_eq!(
        replan_difference(&scan(&held), &scan(&rebuilt), Matching::Ordered),
        None
    );
    assert_eq!(
        replan_difference(
            &scan(&view(scan(&held))),
            &scan(&view(scan(&rebuilt))),
            Matching::Named
        ),
        None
    );
    assert_eq!(
        replan_difference(&scan(&held), &scan(&other), Matching::Ordered),
        Some(RELATION)
    );
}
