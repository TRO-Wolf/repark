use super::super::*;

use datafusion::prelude::SessionContext;
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, FileNameGenerator, LocationGenerator,
};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

fn count(stats: &IcebergIoStats, op: IcebergIoOp, class: IcebergFileClass) -> IcebergIoCount {
    stats.get(op, class)
}

fn one(requests: u64, bytes: u64) -> IcebergIoCount {
    IcebergIoCount { requests, bytes }
}

#[tokio::test]
async fn glue_and_s3tables_counted_builders_answer_as_the_plain_builders() {
    let caches = CatalogCaches::disabled();
    let props = HashMap::from([
        ("region_name".to_string(), "us-east-2".to_string()),
        ("aws_access_key_id".to_string(), "AKIAEXAMPLE".to_string()),
        ("aws_secret_access_key".to_string(), "secret".to_string()),
    ]);
    let glue = glue_catalog_counted(&props, &caches)
        .await
        .expect("a counted Glue catalog registers without a warehouse");
    assert_eq!(glue.name(), "glue");
    let s3tables = s3tables_catalog_counted(&HashMap::<String, String>::new(), &caches)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        s3tables.contains(S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN),
        "got: {s3tables}"
    );
}

fn sample_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

async fn table_with_rows(
    warehouse: &str,
    caches: &CatalogCaches,
) -> (SessionContext, Arc<dyn Catalog>) {
    let catalog = memory_catalog_cached(warehouse, caches).await.unwrap();
    let sales = NamespaceIdent::new("sales".to_string());
    catalog
        .create_namespace(&sales, HashMap::new())
        .await
        .unwrap();
    let creation = TableCreation::builder()
        .name("orders".to_string())
        .location(format!("{warehouse}/sales/orders"))
        .schema(sample_schema())
        .properties(HashMap::new())
        .build();
    catalog.create_table(&sales, creation).await.unwrap();
    let ctx = SessionContext::new();
    register_iceberg_catalog(&ctx, "ice", Arc::clone(&catalog))
        .await
        .unwrap();
    ctx.sql("INSERT INTO ice.sales.orders VALUES (1, 'alan'), (2, 'turing'), (3, 'grace')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    (ctx, catalog)
}

fn files_under(root: &std::path::Path, found: &mut Vec<String>) {
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files_under(&path, found);
        } else {
            found.push(path.to_str().unwrap().to_string());
        }
    }
}

#[tokio::test]
async fn the_classifier_reads_the_paths_repark_writes() {
    let dir = TempDir::new().unwrap();
    let warehouse = dir.path().to_str().unwrap();
    let caches = CatalogCaches::default();
    let (_ctx, catalog) = table_with_rows(warehouse, &caches).await;
    let mut found = Vec::new();
    files_under(dir.path(), &mut found);
    let mut seen = HashMap::new();
    for path in &found {
        let class = classify_iceberg_path(path);
        assert_ne!(class, IcebergFileClass::Other, "unclassified {path}");
        *seen.entry(class).or_insert(0_usize) += 1;
    }
    for class in [
        IcebergFileClass::TableMetadata,
        IcebergFileClass::ManifestList,
        IcebergFileClass::Manifest,
        IcebergFileClass::DataFile,
    ] {
        assert!(seen.contains_key(&class), "no {class:?} among {found:?}");
    }

    let table = catalog
        .load_table(&TableIdent::from_strs(["sales", "orders"]).unwrap())
        .await
        .unwrap();
    let locations = DefaultLocationGenerator::new(table.metadata().clone()).unwrap();
    for (prefix, format) in [
        ("pos-del", DataFileFormat::Parquet),
        ("dv", DataFileFormat::Puffin),
    ] {
        let names = DefaultFileNameGenerator::new(
            prefix.to_string(),
            Some("0199-uuid".to_string()),
            format,
        );
        let path = locations.generate_location(None, &names.generate_file_name());
        assert_eq!(
            classify_iceberg_path(&path),
            IcebergFileClass::DeleteFile,
            "path {path}"
        );
    }
}

#[tokio::test]
async fn a_scan_reads_data_file_ranges_through_the_counter() {
    let dir = TempDir::new().unwrap();
    let caches = CatalogCaches::default();
    let (ctx, _catalog) = table_with_rows(dir.path().to_str().unwrap(), &caches).await;
    caches.reset_io_stats();
    let batches = ctx
        .sql("SELECT id, name FROM ice.sales.orders")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        batches
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );
    let stats = caches.io_stats();
    let ranged = count(&stats, IcebergIoOp::RangedRead, IcebergFileClass::DataFile);
    assert!(ranged.requests > 0, "stats {stats:?}");
    assert!(ranged.bytes > 0, "stats {stats:?}");
    let footer = count(&stats, IcebergIoOp::FooterRead, IcebergFileClass::DataFile);
    assert_eq!(footer.requests, 1, "stats {stats:?}");
    assert!(footer.bytes > 0, "stats {stats:?}");
}

async fn second_load_metadata_reads(caches: &CatalogCaches) -> u64 {
    let dir = TempDir::new().unwrap();
    let (_ctx, catalog) = table_with_rows(dir.path().to_str().unwrap(), caches).await;
    let ident = TableIdent::from_strs(["sales", "orders"]).unwrap();
    catalog.load_table(&ident).await.unwrap();
    caches.reset_io_stats();
    catalog.load_table(&ident).await.unwrap();
    caches
        .io_stats()
        .by_class(IcebergFileClass::TableMetadata)
        .requests
}

#[tokio::test]
async fn the_metadata_cache_cuts_metadata_json_reads_on_a_second_load() {
    let uncached = second_load_metadata_reads(&CatalogCaches::disabled()).await;
    let cached = second_load_metadata_reads(&CatalogCaches::default()).await;
    assert!(uncached >= 1, "uncached second load read {uncached}");
    assert!(cached < uncached, "cached {cached} vs uncached {uncached}");
}

#[test]
fn caches_share_one_counter_set_across_clones() {
    let caches = CatalogCaches::default();
    let clone = caches.clone();
    caches
        .io_counters()
        .record(IcebergIoOp::Read, IcebergFileClass::Manifest, 1, 42);
    assert_eq!(clone.io_stats().by_op(IcebergIoOp::Read), one(1, 42));
    clone.reset_io_stats();
    assert_eq!(caches.io_stats().total(), one(0, 0));
}
