use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataFile, Datum, FormatVersion, NestedField, PrimitiveType, Schema, Transform, Type,
    UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::IcebergTableProvider;
use repark_iceberg::write::merge::{
    InsertAction, InsertClause, MatchedAction, MatchedClause, MergeSpec, execute_merge,
};
use repark_iceberg::write::predicate_dml::{PredicateDmlSpec, execute_predicate_dml};
use repark_iceberg::write::{
    FilterValidation, SnapshotRefKind, SnapshotRefRetention, commit_append_with_summary,
    commit_overwrite_by_filter_with_summary, commit_overwrite_replace_all_with_summary,
    commit_replace_partitions_with_summary, create_or_replace_snapshot_ref,
};
use repark_iceberg::{write_data_files, write_partitioned_data_files};
use serde::Deserialize;
use serde_json::Value;
use tempfile::TempDir;

const FIXTURE: &str = include_str!("ref_retention_grid.json");
const FIELDS: [&str; 3] = [
    "min-snapshots-to-keep",
    "max-snapshot-age-ms",
    "max-ref-age-ms",
];
const SEED_VALUES: &str = "INSERT INTO t VALUES (1, 'a', 'x'), (2, 'b', 'x'), (3, 'c', 'y')";
const NEW_VALUES: &str = "INSERT INTO t VALUES (7, 'n7', 'y')";
const NEW_ROW: &[(i64, &str, &str)] = &[(7, "n7", "y")];
const WAP_ID: &str = "w1";
const BRANCH: &str = "b1";

const APPEND_DOORS: &[&str] = &[
    "sqlvalues",
    "sqlselect",
    "writeto_append",
    "saveastable_append",
    "insertinto",
    "branch_sqlvalues",
    "branch_writeto_append",
];
const OVERWRITE_DOORS: &[&str] = &[
    "insertoverwrite",
    "writeto_overwrite",
    "writeto_overwritepartitions",
    "insertoverwrite_dynamic",
];
const DELETE_DOORS: &[&str] = &["delete", "branch_delete"];
const UPDATE_MERGE_DOORS: &[&str] = &["update", "merge", "branch_update"];
const WAP_DOORS: &[&str] = &["wap_id_cherrypick", "wap_branch"];
const FAMILIES: [&[&str]; 5] = [
    APPEND_DOORS,
    OVERWRITE_DOORS,
    DELETE_DOORS,
    UPDATE_MERGE_DOORS,
    WAP_DOORS,
];

#[derive(Deserialize)]
struct Fixture {
    fields: Vec<String>,
    cells: Vec<Cell>,
}

#[derive(Deserialize)]
struct Cell {
    #[serde(rename = "cell")]
    id: String,
    door: String,
    format_version: u8,
    mode: String,
    snapshot_log_delta: usize,
    metadata_files_delta: usize,
    refs: BTreeMap<String, WantRef>,
}

#[derive(Deserialize)]
struct WantRef {
    kind: String,
    moved: bool,
    before: Vec<Option<i64>>,
    after: Vec<Option<i64>>,
}

struct Grid {
    _warehouse: TempDir,
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
}

enum Commit {
    Main,
    Branch,
    Staged,
}

fn fixture() -> Fixture {
    serde_json::from_str(FIXTURE).expect("parse the Spark ref-retention fixture")
}

async fn memory_catalog(warehouse: &TempDir) -> Arc<dyn Catalog> {
    let path = warehouse
        .path()
        .to_str()
        .expect("utf-8 warehouse path")
        .to_string();
    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]),
            )
            .await
            .expect("build memory catalog"),
    );
    catalog
        .create_namespace(&NamespaceIdent::new("ns".to_string()), HashMap::new())
        .await
        .expect("create namespace");
    catalog
}

fn creation(cell: &Cell) -> TableCreation {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "data", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "cat", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("table schema");
    let mode = if cell.mode == "mor" {
        "merge-on-read"
    } else {
        "copy-on-write"
    };
    let properties = ["write.delete.mode", "write.update.mode", "write.merge.mode"]
        .map(|key| (key.to_string(), mode.to_string()));
    let format_version = if cell.format_version == 3 {
        FormatVersion::V3
    } else {
        FormatVersion::V2
    };
    let builder = TableCreation::builder()
        .name("t".to_string())
        .schema(schema)
        .properties(properties)
        .format_version(format_version);
    if cell.door == "insertoverwrite_dynamic" {
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(3, "cat", Transform::Identity)
            .expect("identity partition on cat")
            .build();
        builder.partition_spec(spec).build()
    } else {
        builder.build()
    }
}

async fn load(grid: &Grid) -> Table {
    grid.catalog
        .load_table(&grid.ident)
        .await
        .expect("load the grid table")
}

fn plain_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("data", DataType::Utf8, true),
        Field::new("cat", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
    ];
    RecordBatch::try_new(schema, columns).expect("source batch")
}

fn register_source(ctx: &SessionContext, rows: &[(i64, &str, &str)]) {
    let batch = plain_batch(rows);
    let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("source table");
    ctx.register_table("src", Arc::new(table))
        .expect("register src");
}

async fn run_sql(grid: &Grid, commit: &Commit, sql: &str, source: &[(i64, &str, &str)]) {
    let provider = IcebergTableProvider::try_new(
        Arc::clone(&grid.catalog),
        grid.ident.namespace().clone(),
        grid.ident.name(),
    )
    .await
    .expect("fork table provider");
    let provider = match commit {
        Commit::Main => provider,
        Commit::Branch => provider.with_commit_branch(BRANCH),
        Commit::Staged => provider
            .with_stage_only(true)
            .with_snapshot_properties(HashMap::from([("wap.id".to_string(), WAP_ID.to_string())])),
    };
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider))
        .expect("register t");
    if !source.is_empty() {
        register_source(&ctx, source);
    }
    let frame = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan {sql}: {error}"));
    frame
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run {sql}: {error}"));
}

async fn prepared(cell: &Cell) -> Grid {
    let warehouse = TempDir::new().expect("temp warehouse");
    let catalog = memory_catalog(&warehouse).await;
    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "t".to_string());
    catalog
        .create_table(ident.namespace(), creation(cell))
        .await
        .expect("create the grid table");
    let grid = Grid {
        _warehouse: warehouse,
        catalog,
        ident,
    };
    run_sql(&grid, &Commit::Main, SEED_VALUES, &[]).await;
    let seed = load(&grid)
        .await
        .metadata()
        .current_snapshot_id()
        .expect("seed snapshot");
    for (name, want) in &cell.refs {
        let retention = SnapshotRefRetention {
            min_snapshots_to_keep: want.before[0]
                .map(|value| i32::try_from(value).expect("min-snapshots-to-keep fits i32")),
            max_snapshot_age_ms: want.before[1],
            max_ref_age_ms: want.before[2],
        };
        if name == "main" && retention.is_empty() {
            continue;
        }
        let kind = if want.kind == "tag" {
            SnapshotRefKind::Tag
        } else {
            SnapshotRefKind::Branch
        };
        create_or_replace_snapshot_ref(
            grid.catalog.as_ref(),
            &grid.ident,
            kind,
            name,
            seed,
            retention,
        )
        .await
        .unwrap_or_else(|error| panic!("{}: create ref {name}: {error}", cell.id));
    }
    if WAP_DOORS.contains(&cell.door.as_str()) {
        let table = load(&grid).await;
        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("write.wap.enabled".to_string(), "true".to_string())
            .apply(tx)
            .expect("apply write.wap.enabled");
        tx.commit(grid.catalog.as_ref())
            .await
            .expect("commit write.wap.enabled");
    }
    grid
}

async fn staged_files(table: &Table, rows: &[(i64, &str, &str)]) -> Vec<DataFile> {
    let schema = Arc::new(
        schema_to_arrow_schema(table.metadata().current_schema()).expect("table arrow schema"),
    );
    let plain = plain_batch(rows);
    let columns = plain
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| cast(column, field.data_type()).expect("cast to the table type"))
        .collect();
    let batch = RecordBatch::try_new(schema, columns).expect("table batch");
    let staged = if table.metadata().default_partition_spec().is_unpartitioned() {
        write_data_files(table, vec![batch]).await
    } else {
        write_partitioned_data_files(table, vec![batch]).await
    };
    staged.expect("stage data files")
}

async fn owned_write(grid: &Grid, door: &str) {
    let table = load(grid).await;
    let catalog = &grid.catalog;
    let committed = match door {
        "writeto_append" | "saveastable_append" => {
            let files = staged_files(&table, NEW_ROW).await;
            commit_append_with_summary(catalog, &table, files, &[], None).await
        }
        "branch_writeto_append" => {
            let files = staged_files(&table, NEW_ROW).await;
            commit_append_with_summary(catalog, &table, files, &[], Some(BRANCH)).await
        }
        "insertoverwrite" => {
            let files = staged_files(&table, &[(2, "b", "x"), (3, "c", "y")]).await;
            commit_overwrite_replace_all_with_summary(catalog, &table, files, None, &[], None).await
        }
        "writeto_overwrite" => {
            let files = staged_files(&table, NEW_ROW).await;
            let filter = Reference::new("id").greater_than(Datum::long(0));
            let validation = FilterValidation {
                isolation: None,
                validate_from_snapshot_id: None,
            };
            commit_overwrite_by_filter_with_summary(
                catalog,
                &table,
                files,
                filter,
                None,
                &[],
                validation,
            )
            .await
        }
        "writeto_overwritepartitions" | "insertoverwrite_dynamic" => {
            let rows: &[(i64, &str, &str)] = if door == "insertoverwrite_dynamic" {
                &[(8, "n8", "x")]
            } else {
                NEW_ROW
            };
            let files = staged_files(&table, rows).await;
            commit_replace_partitions_with_summary(catalog, &table, files, None, &[], None).await
        }
        other => panic!("door {other} has no in-process driver"),
    };
    committed.unwrap_or_else(|error| panic!("{door}: {error}"));
}

async fn predicate_dml(grid: &Grid, selection: &str, assignments: Option<Vec<(String, String)>>) {
    let spec = PredicateDmlSpec {
        target: grid.ident.clone(),
        target_alias: "t".to_string(),
        selection_sql: selection.to_string(),
        assignments,
        case_insensitive: true,
        branch: None,
    };
    execute_predicate_dml(&SessionContext::new(), &grid.catalog, &spec)
        .await
        .unwrap_or_else(|error| panic!("predicate DML {selection}: {error}"));
}

async fn merge(grid: &Grid) {
    let ctx = SessionContext::new();
    register_source(&ctx, &[(2, "m", "x"), (9, "n9", "z")]);
    let spec = MergeSpec {
        target: grid.ident.clone(),
        target_alias: "t".to_string(),
        source_from_sql: "src".to_string(),
        source_alias: "s".to_string(),
        on_sql: "t.id = s.id".to_string(),
        matched: vec![MatchedClause {
            predicate_sql: None,
            action: MatchedAction::UpdateAll,
        }],
        not_matched: vec![InsertClause {
            predicate_sql: None,
            action: InsertAction::All,
        }],
        not_matched_by_source: Vec::new(),
        commit_branch: None,
        case_insensitive: true,
        schema_evolution: false,
    };
    execute_merge(&ctx, &grid.catalog, &spec)
        .await
        .unwrap_or_else(|error| panic!("MERGE: {error}"));
}

async fn wap_publish(grid: &Grid) {
    run_sql(grid, &Commit::Staged, NEW_VALUES, &[]).await;
    let table = load(grid).await;
    let staged = table
        .metadata()
        .snapshots()
        .find(|snapshot| {
            snapshot
                .summary()
                .additional_properties
                .get("wap.id")
                .is_some_and(|id| id == WAP_ID)
        })
        .map(|snapshot| snapshot.snapshot_id())
        .expect("the staged WAP snapshot");
    let tx = Transaction::new(&table);
    let tx = tx
        .cherry_pick(staged)
        .apply(tx)
        .expect("apply the cherry-pick");
    tx.commit(grid.catalog.as_ref())
        .await
        .expect("commit the cherry-pick");
}

async fn run_door(cell: &Cell, grid: &Grid) {
    match cell.door.as_str() {
        "sqlvalues" => run_sql(grid, &Commit::Main, NEW_VALUES, &[]).await,
        "sqlselect" => {
            let sql = "INSERT INTO t SELECT id + 100, data, cat FROM t";
            run_sql(grid, &Commit::Main, sql, &[]).await;
        }
        "insertinto" => {
            run_sql(
                grid,
                &Commit::Main,
                "INSERT INTO t SELECT * FROM src",
                NEW_ROW,
            )
            .await;
        }
        "branch_sqlvalues" | "wap_branch" => run_sql(grid, &Commit::Branch, NEW_VALUES, &[]).await,
        "branch_delete" => {
            run_sql(grid, &Commit::Branch, "DELETE FROM t WHERE id = 1", &[]).await;
        }
        "branch_update" => {
            let sql = "UPDATE t SET data = 'u' WHERE id = 2";
            run_sql(grid, &Commit::Branch, sql, &[]).await;
        }
        "delete" => predicate_dml(grid, "id = 1", None).await,
        "update" => {
            let assignments = vec![("data".to_string(), "'u'".to_string())];
            predicate_dml(grid, "id = 2", Some(assignments)).await;
        }
        "merge" => merge(grid).await,
        "wap_id_cherrypick" => wap_publish(grid).await,
        door => owned_write(grid, door).await,
    }
}

async fn metadata_json(grid: &Grid) -> Value {
    serde_json::to_value(load(grid).await.metadata()).expect("serialize table metadata")
}

fn values(fields: &[String], reference: &Value) -> Vec<Option<i64>> {
    fields
        .iter()
        .map(|field| reference.get(field).and_then(Value::as_i64))
        .collect()
}

fn ref_names(metadata: &Value) -> BTreeSet<String> {
    metadata["refs"]
        .as_object()
        .map(|refs| refs.keys().cloned().collect())
        .unwrap_or_default()
}

fn log_len(metadata: &Value, key: &str) -> usize {
    metadata[key].as_array().map_or(0, Vec::len)
}

fn ref_mismatches(
    fields: &[String],
    cell: &Cell,
    before: &Value,
    after: &Value,
    out: &mut Vec<String>,
) {
    let id = &cell.id;
    for (name, want) in &cell.refs {
        let was = &before["refs"][name.as_str()];
        let now = &after["refs"][name.as_str()];
        if values(fields, was) != want.before {
            out.push(format!(
                "{id}: {name} before {:?}, Spark had {:?}",
                values(fields, was),
                want.before
            ));
        }
        if now["type"].as_str() != Some(want.kind.as_str()) {
            out.push(format!(
                "{id}: {name} is {}, Spark has a {}",
                now["type"], want.kind
            ));
        }
        let moved = was["snapshot-id"] != now["snapshot-id"];
        if moved != want.moved {
            out.push(format!(
                "{id}: {name} moved {moved}, Spark moved {}",
                want.moved
            ));
        }
        if want.moved {
            let got = values(fields, now);
            if got != want.after {
                out.push(format!(
                    "{id}: {name} after {got:?}, Spark kept {:?}",
                    want.after
                ));
            }
        } else if was != now {
            out.push(format!(
                "{id}: {name} changed {was} -> {now}, Spark left it"
            ));
        }
    }
}

fn mismatches(fields: &[String], cell: &Cell, before: &Value, after: &Value) -> Vec<String> {
    let id = &cell.id;
    let mut out = Vec::new();
    let wanted: BTreeSet<String> = cell.refs.keys().cloned().collect();
    if ref_names(after) != wanted {
        out.push(format!(
            "{id}: refs {:?}, Spark {wanted:?}",
            ref_names(after)
        ));
    }
    ref_mismatches(fields, cell, before, after, &mut out);
    for (key, delta) in [
        ("snapshot-log", cell.snapshot_log_delta),
        ("metadata-log", cell.metadata_files_delta),
    ] {
        let grew = log_len(after, key).checked_sub(log_len(before, key));
        if grew != Some(delta) {
            out.push(format!("{id}: {key} grew {grew:?}, Spark {delta}"));
        }
    }
    out
}

async fn run_family(doors: &[&str]) {
    let fixture = fixture();
    let mut failures = Vec::new();
    let mut ran = 0usize;
    for door in doors {
        assert!(
            fixture.cells.iter().any(|cell| cell.door == *door),
            "door {door} has no measured cell"
        );
    }
    for cell in fixture
        .cells
        .iter()
        .filter(|cell| doors.contains(&cell.door.as_str()))
    {
        let grid = prepared(cell).await;
        let before = metadata_json(&grid).await;
        run_door(cell, &grid).await;
        let after = metadata_json(&grid).await;
        failures.extend(mismatches(&fixture.fields, cell, &before, &after));
        ran += 1;
    }
    assert!(
        failures.is_empty(),
        "{} differences from Spark over {ran} cells:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn every_measured_door_belongs_to_one_family() {
    let fixture = fixture();
    assert_eq!(fixture.fields, FIELDS);
    assert_eq!(fixture.cells.len(), 126);
    let measured: BTreeSet<&str> = fixture
        .cells
        .iter()
        .map(|cell| cell.door.as_str())
        .collect();
    let mut grouped = BTreeSet::new();
    for family in FAMILIES {
        for door in family {
            assert!(grouped.insert(*door), "door {door} sits in two families");
        }
    }
    assert_eq!(measured, grouped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_doors_keep_the_retention_of_the_branch_they_move() {
    run_family(APPEND_DOORS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overwrite_doors_keep_the_retention_of_the_branch_they_move() {
    run_family(OVERWRITE_DOORS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_doors_keep_the_retention_of_the_branch_they_move() {
    run_family(DELETE_DOORS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_and_merge_doors_keep_the_retention_of_the_branch_they_move() {
    run_family(UPDATE_MERGE_DOORS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wap_doors_keep_the_retention_of_the_branch_they_move() {
    run_family(WAP_DOORS).await;
}
