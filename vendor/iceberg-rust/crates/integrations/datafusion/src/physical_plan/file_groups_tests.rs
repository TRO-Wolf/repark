use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array, StringArray};
use datafusion::common::Result as DFResult;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{
    DataFile, FormatVersion, Literal, NestedField, NullOrder, PrimitiveType, Schema, SortDirection,
    SortField, SortOrder, Transform, Type, UnboundPartitionSpec,
};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

use crate::{IcebergCatalogProvider, SingleRewriteWriter};

const FILES: i32 = 6;
const ROWS: i32 = 50;

type Row = (i32, i32, String);

#[derive(Clone, Copy, Default)]
struct Shape {
    v3: bool,
    partitioned: bool,
    sorted: bool,
}

struct Fixture {
    catalog: Arc<MemoryCatalog>,
    ident: TableIdent,
    ctx: SessionContext,
    warehouse: TempDir,
}

fn part_of(id: i32) -> i32 {
    id / ROWS % 3
}

async fn fixture(shape: Shape, target_partitions: usize) -> Fixture {
    fixture_with(shape, target_partitions, 1).await
}

async fn fixture_with(shape: Shape, target_partitions: usize, min_group_bytes: usize) -> Fixture {
    let warehouse = TempDir::new().expect("warehouse");
    let root = warehouse.path().to_str().expect("utf-8").to_string();
    let catalog = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), root)]),
            )
            .await
            .expect("catalog"),
    );
    let namespace = NamespaceIdent::new("ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "part", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "v", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    let mut spec = UnboundPartitionSpec::builder().with_spec_id(0);
    if shape.partitioned {
        spec = spec
            .add_partition_field(2, "part", Transform::Identity)
            .expect("partition field");
    }
    let sort_order = shape.sorted.then(|| {
        SortOrder::builder()
            .with_sort_field(
                SortField::builder()
                    .source_id(1)
                    .transform(Transform::Identity)
                    .direction(SortDirection::Ascending)
                    .null_order(NullOrder::First)
                    .build(),
            )
            .build(&schema)
            .expect("sort order")
    });
    let creation = TableCreation::builder()
        .name("t".to_string())
        .schema(schema)
        .partition_spec(spec.build())
        .sort_order_opt(sort_order)
        .format_version(if shape.v3 {
            FormatVersion::V3
        } else {
            FormatVersion::V2
        })
        .build();
    catalog
        .create_table(&namespace, creation)
        .await
        .expect("table");
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(target_partitions)
            .with_repartition_file_min_size(min_group_bytes),
    );
    let provider = IcebergCatalogProvider::try_new(catalog.clone())
        .await
        .expect("provider");
    ctx.register_catalog("ice", Arc::new(provider));
    let fixture = Fixture {
        catalog,
        ident: TableIdent::new(namespace, "t".to_string()),
        ctx,
        warehouse,
    };
    for file in 0..FILES {
        let rows: Vec<String> = (file * ROWS..(file + 1) * ROWS)
            .map(|id| format!("({id}, {}, 'r{id}')", part_of(id)))
            .collect();
        fixture
            .run(&format!("INSERT INTO ice.ns.t VALUES {}", rows.join(", ")))
            .await
            .expect("one file");
    }
    fixture
}

impl Fixture {
    async fn run(&self, statement: &str) -> DFResult<()> {
        self.ctx.sql(statement).await?.collect().await.map(|_| ())
    }

    async fn files(&self) -> Vec<DataFile> {
        let table = self.catalog.load_table(&self.ident).await.expect("load");
        let snapshot = table.metadata().current_snapshot().expect("snapshot");
        let list = snapshot
            .load_manifest_list(table.file_io(), table.metadata())
            .await
            .expect("manifest list");
        let mut files = Vec::new();
        for manifest in list.entries() {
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
        files.sort_by_key(ids);
        files
    }

    async fn snapshots(&self) -> usize {
        let table = self.catalog.load_table(&self.ident).await.expect("load");
        table.metadata().snapshots().count()
    }

    async fn rows(&self) -> Vec<Row> {
        let batches = self
            .ctx
            .sql("SELECT id, part, arrow_cast(v, 'Utf8') FROM ice.ns.t")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("rows");
        let mut rows = Vec::new();
        for batch in &batches {
            let int = |column: usize| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("Int32")
                    .clone()
            };
            let (ids, parts) = (int(0), int(1));
            let texts = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Utf8");
            for row in 0..batch.num_rows() {
                assert!(!texts.is_null(row));
                rows.push((
                    ids.value(row),
                    parts.value(row),
                    texts.value(row).to_string(),
                ));
            }
        }
        rows.sort();
        rows
    }

    fn parquet_files(&self) -> usize {
        let mut folders = vec![self.warehouse.path().to_path_buf()];
        let mut found = 0;
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).expect("folder").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    folders.push(path);
                } else if path.extension().is_some_and(|kind| kind == "parquet") {
                    found += 1;
                }
            }
        }
        found
    }
}

fn ids(file: &DataFile) -> (i32, i32) {
    let bound = |datum: Option<&iceberg::spec::Datum>| match datum.map(|datum| datum.literal()) {
        Some(iceberg::spec::PrimitiveLiteral::Int(value)) => *value,
        other => panic!("no id bound: {other:?}"),
    };
    (
        bound(file.lower_bounds().get(&1)),
        bound(file.upper_bounds().get(&1)),
    )
}

fn source_files(files: &[DataFile]) -> Vec<(i32, i32, u64)> {
    files
        .iter()
        .map(|file| {
            let (low, high) = ids(file);
            (low / ROWS, high / ROWS, file.record_count())
        })
        .collect()
}

fn expected(change: impl Fn(i32) -> Option<Row>) -> Vec<Row> {
    (0..FILES * ROWS).filter_map(change).collect()
}

fn unchanged(id: i32) -> Row {
    (id, part_of(id), format!("r{id}"))
}

const DELETE: &str = "DELETE FROM ice.ns.t WHERE id % 10 IN (3, 33)";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_on_write_rewrites_each_affected_file_on_its_own() {
    for v3 in [false, true] {
        for partitioned in [false, true] {
            let shape = Shape {
                v3,
                partitioned,
                sorted: false,
            };
            let table = fixture(shape, 8).await;
            table.run(DELETE).await.expect("DELETE");
            let one_each = |rows: u64| {
                (0..FILES)
                    .map(|file| (file, file, rows))
                    .collect::<Vec<_>>()
            };
            assert_eq!(source_files(&table.files().await), one_each(45));
            assert_eq!(
                table.rows().await,
                expected(|id| (id % 10 != 3).then(|| unchanged(id)))
            );
            table
                .run("UPDATE ice.ns.t SET v = 'u' WHERE v LIKE '%5'")
                .await
                .expect("UPDATE");
            assert_eq!(source_files(&table.files().await), one_each(45));
            assert_eq!(
                table.rows().await,
                expected(|id| match id % 10 {
                    3 => None,
                    5 => Some((id, part_of(id), "u".to_string())),
                    _ => Some(unchanged(id)),
                })
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn target_partitions_bound_the_writers_and_untouched_files_stay() {
    let table = fixture(Shape::default(), 2).await;
    table.run(DELETE).await.expect("DELETE");
    assert_eq!(
        source_files(&table.files().await),
        vec![(0, 2, 135), (3, 5, 135)]
    );
    let table = fixture(Shape::default(), 8).await;
    let before: HashSet<String> = table
        .files()
        .await
        .iter()
        .map(|file| file.file_path().to_string())
        .collect();
    table
        .run("DELETE FROM ice.ns.t WHERE id IN (1, 60)")
        .await
        .expect("DELETE");
    let after = table.files().await;
    let kept = after
        .iter()
        .filter(|file| before.contains(file.file_path()))
        .count();
    assert_eq!((after.len(), kept), (6, 4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_files_share_one_writer() {
    let ten_mebibytes = 10 * 1024 * 1024;
    let table = fixture_with(Shape::default(), 8, ten_mebibytes).await;
    table.run(DELETE).await.expect("DELETE");
    assert_eq!(source_files(&table.files().await), vec![(0, 5, 270)]);
    let shape = Shape {
        partitioned: true,
        ..Shape::default()
    };
    let table = fixture_with(shape, 8, ten_mebibytes).await;
    table.run(DELETE).await.expect("DELETE");
    let files = table.files().await;
    assert_eq!(
        source_files(&files),
        vec![(0, 3, 90), (1, 4, 90), (2, 5, 90)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_that_moves_rows_or_a_sorted_table_uses_one_writer() {
    let shape = Shape {
        partitioned: true,
        ..Shape::default()
    };
    let table = fixture(shape, 8).await;
    table
        .run("UPDATE ice.ns.t SET part = 9 WHERE id % 10 IN (3)")
        .await
        .expect("UPDATE");
    let mut files: Vec<(Option<Literal>, u64)> = table
        .files()
        .await
        .iter()
        .map(|file| (file.partition()[0].clone(), file.record_count()))
        .collect();
    files.sort_by_key(|(value, _)| format!("{value:?}"));
    assert_eq!(
        files,
        vec![
            (Some(Literal::int(0)), 90),
            (Some(Literal::int(1)), 90),
            (Some(Literal::int(2)), 90),
            (Some(Literal::int(9)), 30),
        ]
    );
    let shape = Shape {
        sorted: true,
        ..Shape::default()
    };
    let table = fixture(shape, 8).await;
    table.run(DELETE).await.expect("DELETE");
    assert_eq!(source_files(&table.files().await), vec![(0, 5, 270)]);
    assert_eq!(
        table.rows().await,
        expected(|id| (id % 10 != 3).then(|| unchanged(id)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_with_a_single_writer_rewrites_every_file_into_one() {
    let table = fixture(Shape::default(), 8).await;
    let state = table.ctx.state_ref();
    state
        .write()
        .config_mut()
        .set_extension(Arc::new(SingleRewriteWriter));
    table.run(DELETE).await.expect("DELETE");
    assert_eq!(source_files(&table.files().await), vec![(0, 5, 270)]);
    assert_eq!(
        table.rows().await,
        expected(|id| (id % 10 != 3).then(|| unchanged(id)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_that_fails_commits_nothing_and_leaves_no_file() {
    for min_group_bytes in [1, 10 * 1024 * 1024] {
        let table = fixture_with(Shape::default(), 8, min_group_bytes).await;
        let (snapshots, files) = (table.snapshots().await, table.parquet_files());
        table
            .run("UPDATE ice.ns.t SET v = CAST(1 / (id - 299) AS VARCHAR) WHERE id IN (1, 60, 299)")
            .await
            .expect_err("the last file divides by zero");
        assert_eq!(table.snapshots().await, snapshots);
        assert_eq!(table.parquet_files(), files);
        assert_eq!(table.rows().await, expected(|id| Some(unchanged(id))));
    }
}
