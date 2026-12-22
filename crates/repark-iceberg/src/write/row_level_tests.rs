use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::{LocalFsStorageFactory, StorageFactory};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataFile, FormatVersion, Literal, ManifestContentType, NestedField, NullOrder, Operation,
    PrimitiveType, Schema, SortDirection, Transform, Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

use super::concurrency::{WriteConcurrency, with_write_concurrency};
use super::merge::target_table::{register_target_scan, split_tasks};
use super::merge::{
    InsertAction, InsertClause, MatchedAction, MatchedClause, MergeSpec, TargetScanStream,
    execute_merge, scratch_schema,
};
use super::partition_spec::{PartitionSpecChange, apply_partition_spec_changes};
use super::predicate_dml::{PredicateDmlSpec, execute_predicate_dml};
use super::sort_order::{WriteSortField, apply_write_order};

const FILES: i32 = 6;
const ROWS: i32 = 100;
const PARTS: i32 = 3;

pub(super) type Row = (i32, Option<String>, i32);

pub(super) struct Fixture {
    _warehouse: TempDir,
    pub(super) root: std::path::PathBuf,
    pub(super) catalog: Arc<dyn Catalog>,
    pub(super) ident: TableIdent,
}

#[derive(Clone, Copy)]
pub(super) struct Shape {
    pub(super) format: FormatVersion,
    pub(super) partitioned: bool,
    pub(super) mode: &'static str,
    pub(super) extra: Option<(&'static str, &'static str)>,
}

pub(super) const PLAIN: Shape = Shape {
    format: FormatVersion::V2,
    partitioned: false,
    mode: "copy-on-write",
    extra: None,
};

pub(super) fn arrow_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("part", DataType::Int32, true),
    ]))
}

pub(super) fn batch(ids: &[i32], text: &str, part: impl Fn(i32) -> i32) -> RecordBatch {
    RecordBatch::try_new(
        arrow_schema(),
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| format!("{text}{id}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                ids.iter().map(|id| part(*id)).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

fn file_of(id: i32) -> i32 {
    id / ROWS
}

pub(super) async fn fixture(shape: Shape) -> Fixture {
    fixture_on(shape, Arc::new(LocalFsStorageFactory)).await
}

pub(super) async fn fixture_on(shape: Shape, storage: Arc<dyn StorageFactory>) -> Fixture {
    let warehouse = TempDir::new().expect("warehouse");
    let path = warehouse.path().to_str().expect("utf-8 path").to_string();
    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(storage)
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]),
            )
            .await
            .expect("memory catalog"),
    );
    fixture_in(shape, warehouse, catalog).await
}

pub(super) async fn fixture_in(
    shape: Shape,
    warehouse: TempDir,
    catalog: Arc<dyn Catalog>,
) -> Fixture {
    let root = warehouse.path().to_path_buf();
    let namespace = NamespaceIdent::new("sales".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "v", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "part", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("schema");
    let mut properties: HashMap<String, String> =
        ["write.delete.mode", "write.update.mode", "write.merge.mode"]
            .into_iter()
            .map(|key| (key.to_string(), shape.mode.to_string()))
            .collect();
    properties.extend(
        shape
            .extra
            .map(|(key, value)| (key.to_string(), value.to_string())),
    );
    let spec = if shape.partitioned {
        UnboundPartitionSpec::builder()
            .add_partition_field(3, "part", Transform::Identity)
            .expect("partition field")
            .build()
    } else {
        UnboundPartitionSpec::builder().build()
    };
    let creation = TableCreation::builder()
        .name("t".to_string())
        .schema(schema)
        .format_version(shape.format)
        .properties(properties)
        .partition_spec(spec)
        .build();
    catalog
        .create_table(&namespace, creation)
        .await
        .expect("create table");
    let ident = TableIdent::new(namespace, "t".to_string());
    for file in 0..FILES {
        let ids: Vec<i32> = (file * ROWS..(file + 1) * ROWS).collect();
        super::append::append(
            &catalog,
            &ident,
            vec![batch(&ids, "r", |id| file_of(id) % PARTS)],
        )
        .await
        .expect("append one file");
    }
    Fixture {
        _warehouse: warehouse,
        root,
        catalog,
        ident,
    }
}

impl Fixture {
    pub(super) async fn table(&self) -> Table {
        self.catalog.load_table(&self.ident).await.expect("load")
    }

    pub(super) async fn files(&self) -> Vec<DataFile> {
        let table = self.table().await;
        let metadata = table.metadata();
        let snapshot = metadata.current_snapshot().expect("snapshot");
        let list = snapshot
            .load_manifest_list(table.file_io(), metadata)
            .await
            .expect("manifest list");
        let mut files = Vec::new();
        for manifest in list.entries() {
            if manifest.content != ManifestContentType::Data {
                continue;
            }
            let manifest = manifest
                .load_manifest(table.file_io())
                .await
                .expect("manifest");
            files.extend(
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| entry.is_alive())
                    .map(|entry| entry.data_file().clone()),
            );
        }
        files.sort_by_key(|file| (bounds(file), file.record_count()));
        files
    }

    async fn column_batches(&self, columns: &[&str]) -> Vec<RecordBatch> {
        self.table()
            .await
            .scan()
            .select(columns.iter().copied())
            .build()
            .expect("scan")
            .to_arrow()
            .await
            .expect("to_arrow")
            .try_collect()
            .await
            .expect("batches")
    }

    pub(super) async fn rows(&self) -> Vec<Row> {
        let mut rows = Vec::new();
        for batch in self.column_batches(&["id", "v", "part"]).await {
            let ids = int32(&batch, 0);
            let texts = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("v");
            let parts = int32(&batch, 2);
            for row in 0..batch.num_rows() {
                let text = (!texts.is_null(row)).then(|| texts.value(row).to_string());
                rows.push((ids.value(row), text, parts.value(row)));
            }
        }
        rows.sort();
        rows
    }

    async fn row_ids(&self) -> BTreeMap<i32, i64> {
        let mut found = BTreeMap::new();
        for batch in self.column_batches(&["id", "_row_id"]).await {
            let ids = int32(&batch, 0);
            let row_ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("_row_id");
            for row in 0..batch.num_rows() {
                found.insert(ids.value(row), row_ids.value(row));
            }
        }
        found
    }

    pub(super) async fn snapshots(&self) -> usize {
        self.table().await.metadata().snapshots().count()
    }

    pub(super) async fn delete(&self, ctx: &SessionContext, selection: &str) -> Result<()> {
        let spec =
            PredicateDmlSpec::identity(self.ident.clone(), "t".to_string(), selection.to_string());
        execute_predicate_dml(ctx, &self.catalog, &spec).await
    }

    pub(super) async fn update(
        &self,
        ctx: &SessionContext,
        set: (&str, &str),
        selection: &str,
    ) -> Result<()> {
        let mut spec =
            PredicateDmlSpec::identity(self.ident.clone(), "t".to_string(), selection.to_string());
        spec.assignments = Some(vec![(set.0.to_string(), set.1.to_string())]);
        execute_predicate_dml(ctx, &self.catalog, &spec).await
    }

    pub(super) fn parquet_files(&self) -> HashSet<std::path::PathBuf> {
        let mut found = self.every_file();
        found.retain(|path| {
            path.extension()
                .is_some_and(|extension| extension == "parquet")
        });
        found
    }

    pub(super) fn every_file(&self) -> HashSet<std::path::PathBuf> {
        files_under(&self.root)
    }
}

pub(super) fn files_under(root: &std::path::Path) -> HashSet<std::path::PathBuf> {
    let mut found = HashSet::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).expect("read folder").flatten() {
            let path = entry.path();
            if path.is_dir() {
                folders.push(path);
            } else if !path.to_string_lossy().ends_with(".metadata.json") {
                found.insert(path);
            }
        }
    }
    found
}

fn int32(batch: &RecordBatch, column: usize) -> &Int32Array {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("Int32 column")
}

fn bounds(file: &DataFile) -> (i32, i32) {
    let bound = |found: Option<&iceberg::spec::Datum>| {
        found
            .and_then(|datum| {
                i32::from_le_bytes(datum.to_bytes().ok()?.as_ref().try_into().ok()?).into()
            })
            .expect("id bound")
    };
    (
        bound(file.lower_bounds().get(&1)),
        bound(file.upper_bounds().get(&1)),
    )
}

pub(super) fn session(target_partitions: usize, writers: usize) -> SessionContext {
    session_with(target_partitions, writers, 1)
}

pub(super) fn session_with(
    target_partitions: usize,
    writers: usize,
    min_group_bytes: usize,
) -> SessionContext {
    let concurrency = WriteConcurrency::new(writers).expect("writers");
    SessionContext::new_with_config(with_write_concurrency(
        SessionConfig::new()
            .with_target_partitions(target_partitions)
            .with_repartition_file_min_size(min_group_bytes),
        concurrency,
    ))
}

pub(super) fn seeded(change: impl Fn(i32) -> Option<Row>) -> Vec<Row> {
    let mut rows: Vec<Row> = (0..FILES * ROWS).filter_map(change).collect();
    rows.sort();
    rows
}

pub(super) fn unchanged(id: i32) -> Row {
    (id, Some(format!("r{id}")), file_of(id) % PARTS)
}

fn assert_one_file_per_source(files: &[DataFile], rows: u64) {
    assert_eq!(files.len(), usize::try_from(FILES).expect("files"));
    for (index, file) in files.iter().enumerate() {
        let index = i32::try_from(index).expect("index");
        let (low, high) = bounds(file);
        assert_eq!((file_of(low), file_of(high)), (index, index));
        assert_eq!(file.record_count(), rows);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_on_write_delete_rewrites_each_affected_file_on_its_own() {
    for format in [FormatVersion::V2, FormatVersion::V3] {
        let table = fixture(Shape { format, ..PLAIN }).await;
        table
            .delete(&session(8, 4), "id % 10 = 3")
            .await
            .expect("DELETE");
        assert_one_file_per_source(&table.files().await, 90);
        assert_eq!(
            table.rows().await,
            seeded(|id| (id % 10 != 3).then(|| unchanged(id)))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_on_write_update_keeps_each_new_row_in_the_file_of_the_old_row() {
    for format in [FormatVersion::V2, FormatVersion::V3] {
        let table = fixture(Shape { format, ..PLAIN }).await;
        table
            .update(
                &session(8, 4),
                ("v", "concat('u', CAST(id AS VARCHAR))"),
                "id % 10 = 3",
            )
            .await
            .expect("UPDATE");
        assert_one_file_per_source(&table.files().await, 100);
        assert_eq!(
            table.rows().await,
            seeded(|id| {
                let mut row = unchanged(id);
                if id % 10 == 3 {
                    row.1 = Some(format!("u{id}"));
                }
                Some(row)
            })
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unaffected_files_stay_and_only_affected_files_are_rewritten() {
    let table = fixture(PLAIN).await;
    let before: HashSet<String> = table
        .files()
        .await
        .iter()
        .map(|file| file.file_path().to_string())
        .collect();
    table
        .delete(&session(8, 4), "id = 3 OR id = 405")
        .await
        .expect("DELETE");
    let after = table.files().await;
    assert_eq!(after.len(), 6);
    let kept = after
        .iter()
        .filter(|file| before.contains(file.file_path()))
        .count();
    assert_eq!(kept, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_files_share_a_writer_so_a_later_delete_still_overwrites() {
    for statement in ["delete", "update", "merge"] {
        let table = fixture(Shape {
            partitioned: true,
            ..PLAIN
        })
        .await;
        let ctx = session_with(8, 4, 10 * 1024 * 1024);
        register_changes(&ctx);
        match statement {
            "delete" => table.delete(&ctx, "id % 10 = 3").await,
            "update" => table.update(&ctx, ("v", "'u'"), "id % 10 = 3").await,
            _ => execute_merge(&ctx, &table.catalog, &merge("changes")).await,
        }
        .expect(statement);
        assert_eq!(table.files().await.len(), 3, "{statement}");
        table.delete(&ctx, "id < 100").await.expect("second DELETE");
        assert_eq!(
            table
                .table()
                .await
                .metadata()
                .current_snapshot()
                .expect("snapshot")
                .summary()
                .operation,
            Operation::Overwrite,
            "{statement}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_that_loses_every_row_is_removed_without_a_replacement() {
    let table = fixture(PLAIN).await;
    table
        .delete(&session(8, 4), "id < 200 OR id = 205")
        .await
        .expect("DELETE");
    let files = table.files().await;
    assert_eq!(
        files.iter().map(DataFile::record_count).collect::<Vec<_>>(),
        vec![99, 100, 100, 100]
    );
    assert_eq!(
        table.rows().await,
        seeded(|id| (id >= 200 && id != 205).then(|| unchanged(id)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_opens_no_more_writers_than_the_session_allows() {
    for (target_partitions, writers, expected) in [(2, 4, 2), (4, 4, 4), (8, 1, 1), (1, 4, 1)] {
        let table = fixture(PLAIN).await;
        table
            .delete(&session(target_partitions, writers), "id % 10 = 3")
            .await
            .expect("DELETE");
        let files = table.files().await;
        assert_eq!(files.len(), expected, "{target_partitions} {writers}");
        assert_eq!(
            table.rows().await,
            seeded(|id| (id % 10 != 3).then(|| unchanged(id)))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_delete_keeps_one_file_per_source_and_its_partition() {
    let table = fixture(Shape {
        partitioned: true,
        ..PLAIN
    })
    .await;
    table
        .delete(&session(8, 4), "id % 10 = 3")
        .await
        .expect("DELETE");
    let files = table.files().await;
    assert_one_file_per_source(&files, 90);
    for file in &files {
        let part = file_of(bounds(file).0) % PARTS;
        assert_eq!(file.partition()[0], Some(Literal::int(part)));
    }
    assert_eq!(
        table.rows().await,
        seeded(|id| (id % 10 != 3).then(|| unchanged(id)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_that_moves_rows_writes_one_file_per_partition_value() {
    let table = fixture(Shape {
        partitioned: true,
        ..PLAIN
    })
    .await;
    table
        .update(&session(8, 4), ("part", "9"), "id % 10 = 3")
        .await
        .expect("UPDATE");
    let mut counts: Vec<(Option<Literal>, u64)> = table
        .files()
        .await
        .iter()
        .map(|file| (file.partition()[0].clone(), file.record_count()))
        .collect();
    counts.sort_by_key(|(value, _)| format!("{value:?}"));
    assert_eq!(
        counts,
        vec![
            (Some(Literal::int(0)), 180),
            (Some(Literal::int(1)), 180),
            (Some(Literal::int(2)), 180),
            (Some(Literal::int(9)), 60),
        ]
    );
    assert_eq!(
        table.rows().await,
        seeded(|id| {
            let mut row = unchanged(id);
            if id % 10 == 3 {
                row.2 = 9;
            }
            Some(row)
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_of_an_older_partition_spec_are_routed_by_the_current_one() {
    let table = fixture(PLAIN).await;
    apply_partition_spec_changes(
        table.catalog.as_ref(),
        &table.ident,
        &[PartitionSpecChange::AddField {
            source_name: "part".to_string(),
            transform: Transform::Identity,
            name: None,
        }],
    )
    .await
    .expect("add a partition field");
    table
        .delete(&session(8, 4), "id % 10 = 3")
        .await
        .expect("DELETE");
    let files = table.files().await;
    assert_eq!(
        files.iter().map(DataFile::record_count).collect::<Vec<_>>(),
        vec![180; 3]
    );
    assert_eq!(
        table.rows().await,
        seeded(|id| (id % 10 != 3).then(|| unchanged(id)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sorted_table_is_still_sorted_as_a_whole() {
    let table = fixture(PLAIN).await;
    apply_write_order(
        table.catalog.as_ref(),
        &table.ident,
        &[WriteSortField {
            name: "id".to_string(),
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        }],
        None,
        repark_common::names::NameRule::IgnoreCase,
    )
    .await
    .expect("declare the sort order");
    table
        .update(&session(8, 4), ("v", "'u'"), "id % 10 = 3")
        .await
        .expect("UPDATE");
    let files = table.files().await;
    assert!(files.len() <= 6, "{}", files.len());
    let ranges: Vec<(i32, i32)> = files.iter().map(bounds).collect();
    assert!(
        ranges.windows(2).all(|pair| pair[0].1 < pair[1].0),
        "{ranges:?}"
    );
    assert!(files.iter().all(|file| file.sort_order_id() == Some(1)));
}

pub(super) fn merge(source: &str) -> MergeSpec {
    MergeSpec {
        target: TableIdent::new(NamespaceIdent::new("sales".to_string()), "t".to_string()),
        target_alias: "t".to_string(),
        source_from_sql: source.to_string(),
        source_alias: "s".to_string(),
        on_sql: "t.id = s.id".to_string(),
        matched: vec![MatchedClause {
            predicate_sql: None,
            action: MatchedAction::Update {
                assignments: vec![("v".to_string(), "s.v".to_string())],
            },
        }],
        not_matched: vec![InsertClause {
            predicate_sql: None,
            action: InsertAction::Explicit {
                columns: ["id", "v", "part"].map(String::from).to_vec(),
                values_sql: ["s.id", "s.v", "s.part"].map(String::from).to_vec(),
            },
        }],
        not_matched_by_source: vec![],
        commit_branch: None,
        case_insensitive: true,
        schema_evolution: false,
    }
}

pub(super) fn register_changes(ctx: &SessionContext) {
    let ids: Vec<i32> = (0..FILES * ROWS + 50)
        .filter(|id| id % 10 == 3 || *id >= FILES * ROWS)
        .collect();
    let rows = batch(&ids, "m", |id| file_of(id) % PARTS);
    let table = MemTable::try_new(arrow_schema(), vec![vec![rows]]).expect("source");
    ctx.register_table("changes", Arc::new(table))
        .expect("register");
}

pub(super) fn merged() -> Vec<Row> {
    let mut rows = seeded(|id| {
        let mut row = unchanged(id);
        if id % 10 == 3 {
            row.1 = Some(format!("m{id}"));
        }
        Some(row)
    });
    rows.extend(
        (FILES * ROWS..FILES * ROWS + 50)
            .map(|id| (id, Some(format!("m{id}")), file_of(id) % PARTS)),
    );
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_on_write_merge_writes_as_many_files_as_it_replaces() {
    for format in [FormatVersion::V2, FormatVersion::V3] {
        let table = fixture(Shape { format, ..PLAIN }).await;
        let ids_before = if format == FormatVersion::V3 {
            table.row_ids().await
        } else {
            BTreeMap::new()
        };
        let ctx = session(8, 4);
        register_changes(&ctx);
        execute_merge(&ctx, &table.catalog, &merge("changes"))
            .await
            .expect("MERGE");
        let files = table.files().await;
        assert_eq!(
            files
                .iter()
                .map(|file| file_of(bounds(file).0))
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 4, 5]
        );
        assert_eq!(table.rows().await, merged());
        if format == FormatVersion::V3 {
            let ids_after = table.row_ids().await;
            for (id, row_id) in &ids_before {
                assert_eq!(ids_after.get(id), Some(row_id), "row {id} keeps its row ID");
            }
            let distinct: HashSet<i64> = ids_after.values().copied().collect();
            assert_eq!(distinct.len(), ids_after.len());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_merge_writes_one_file_per_partition_value() {
    let table = fixture(Shape {
        partitioned: true,
        ..PLAIN
    })
    .await;
    let ctx = session(8, 4);
    register_changes(&ctx);
    execute_merge(&ctx, &table.catalog, &merge("changes"))
        .await
        .expect("MERGE");
    assert_eq!(table.files().await.len(), 3);
    assert_eq!(table.rows().await, merged());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_on_read_statements_give_the_same_rows_as_copy_on_write() {
    for format in [FormatVersion::V2, FormatVersion::V3] {
        let shape = Shape {
            format,
            mode: "merge-on-read",
            ..PLAIN
        };
        let ctx = session(8, 4);
        register_changes(&ctx);
        let deleted = fixture(shape).await;
        deleted.delete(&ctx, "id % 10 = 3").await.expect("DELETE");
        assert_eq!(
            deleted.rows().await,
            seeded(|id| (id % 10 != 3).then(|| unchanged(id)))
        );
        let updated = fixture(shape).await;
        updated
            .update(
                &ctx,
                ("v", "concat('m', CAST(id AS VARCHAR))"),
                "id % 10 = 3",
            )
            .await
            .expect("UPDATE");
        assert_eq!(updated.files().await.len(), 10);
        let merged_table = fixture(shape).await;
        execute_merge(&ctx, &merged_table.catalog, &merge("changes"))
            .await
            .expect("MERGE");
        assert_eq!(merged_table.rows().await, merged());
        let mut expected = merged();
        expected.retain(|row| row.0 < FILES * ROWS);
        assert_eq!(updated.rows().await, expected);
    }
}

fn target_scan(table: &Table, limit: Option<usize>) -> TargetScanStream {
    let write_schema: SchemaRef =
        Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).expect("write schema"));
    TargetScanStream::new(
        table.clone(),
        table.metadata().current_snapshot_id(),
        scratch_schema(&write_schema),
        &write_schema,
        None,
        limit,
        None,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_target_scan_reads_one_file_group_per_partition_and_only_the_named_columns() {
    let table = fixture(PLAIN).await.table_and_guard().await;
    for (limit, target_partitions, expected) in
        [(None, 8, 6), (None, 4, 4), (Some(2), 8, 2), (Some(1), 8, 1)]
    {
        let ctx = session(target_partitions, 4);
        let name = register_target_scan(&ctx, target_scan(&table.0, limit)).expect("register");
        let provider = ctx.table_provider(name.as_str()).await.expect("provider");
        let plan = provider
            .scan(&ctx.state(), Some(&vec![0, 4]), &[], None)
            .await
            .expect("scan");
        assert_eq!(plan.output_partitioning().partition_count(), expected);
        assert_eq!(
            plan.partition_statistics(None)
                .expect("statistics")
                .num_rows,
            datafusion::common::stats::Precision::Inexact(600)
        );
        for _ in 0..2 {
            let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
                .await
                .expect("collect");
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                600
            );
            assert!(batches.iter().all(|batch| {
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .eq(["id", "_pos"])
            }));
        }
        let counted = ctx
            .sql(&format!("SELECT count(*) FROM `{name}`").replace('`', "\""))
            .await
            .expect("count")
            .collect()
            .await
            .expect("count rows");
        let count = counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count");
        assert_eq!(count.value(0), 600);
    }
}

impl Fixture {
    async fn table_and_guard(self) -> (Table, Self) {
        (self.table().await, self)
    }
}

#[tokio::test]
async fn split_tasks_covers_every_file_once_in_order_and_balances_bytes() {
    let table = fixture(PLAIN).await;
    let planned = target_scan(&table.table().await, None)
        .planned_tasks()
        .await
        .expect("plan");
    let mut tasks = planned.as_ref().clone();
    for (size, task) in [80, 10, 10, 10, 10, 40].into_iter().zip(tasks.iter_mut()) {
        task.file_size_in_bytes = size;
    }
    let sizes = |target: usize, limit: Option<usize>| -> Vec<Vec<u64>> {
        split_tasks(&tasks, target, limit, 0)
            .iter()
            .map(|group| group.iter().map(|task| task.file_size_in_bytes).collect())
            .collect()
    };
    assert_eq!(sizes(2, None), vec![vec![80], vec![10, 10, 10, 10, 40]]);
    assert_eq!(sizes(6, None).len(), 6);
    assert_eq!(sizes(64, None).len(), 6);
    assert_eq!(sizes(64, Some(1)).len(), 1);
    for target in 1..8 {
        assert_eq!(
            sizes(target, None).concat(),
            vec![80, 10, 10, 10, 10, 40],
            "{target}"
        );
    }
    assert_eq!(split_tasks(&[], 8, None, 0).len(), 1);
    for (min_group_bytes, groups) in [(1, 6), (40, 3), (160, 1), (161, 1)] {
        assert_eq!(
            split_tasks(&tasks, 64, None, min_group_bytes).len(),
            groups,
            "{min_group_bytes}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_that_cannot_start_leaves_the_table_as_it_was() {
    for statement in ["delete", "update", "merge"] {
        let table = fixture(PLAIN).await;
        crate::write::table_admin::set_table_properties(
            table.catalog.as_ref(),
            &table.ident,
            &HashMap::from([(
                "write.parquet.compression-codec".to_string(),
                "no-such-codec".to_string(),
            )]),
        )
        .await
        .expect("set the codec");
        let before = table.parquet_files();
        let ctx = session(8, 4);
        register_changes(&ctx);
        let result = match statement {
            "delete" => table.delete(&ctx, "id % 10 = 3").await,
            "update" => table.update(&ctx, ("v", "'u'"), "id % 10 = 3").await,
            _ => execute_merge(&ctx, &table.catalog, &merge("changes")).await,
        };
        let error = result.expect_err("the codec is refused");
        assert!(error.to_string().contains("no-such-codec"), "{error}");
        assert_eq!(table.snapshots().await, 6, "{statement}");
        assert_eq!(table.parquet_files(), before, "{statement}");
        assert_eq!(table.rows().await, seeded(|id| Some(unchanged(id))));
    }
}
