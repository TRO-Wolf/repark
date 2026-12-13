use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Decimal128Array, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use tempfile::TempDir;

use super::super::{PredicateDmlSpec, execute_predicate_dml};

const SCALED: [i128; 3] = [
    100_000_000_000,
    1_234_567_899,
    99_999_999_999_999_999_999_999_999_999_876_543_219,
];
const TEXT: [&str; 3] = [
    "2026-01-05 12:34:56",
    "2026-01-05 12:34:56",
    "2026-01-06 00:00:01",
];
const FORMATS: [(&str, FormatVersion); 2] = [("v2", FormatVersion::V2), ("v3", FormatVersion::V3)];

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
        .create_namespace(&NamespaceIdent::new("sales".to_string()), HashMap::new())
        .await
        .expect("create namespace");
    catalog
}

async fn seeded_target(
    catalog: &Arc<dyn Catalog>,
    name: &str,
    format: FormatVersion,
) -> TableIdent {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(
                2,
                "c",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 38,
                    scale: 10,
                }),
            )
            .into(),
            NestedField::optional(3, "s", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("build target schema");
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .format_version(format)
        .properties(HashMap::from([(
            "write.update.mode".to_string(),
            "copy-on-write".to_string(),
        )]))
        .build();
    let namespace = NamespaceIdent::new("sales".to_string());
    catalog
        .create_table(&namespace, creation)
        .await
        .expect("create target table");
    let ident = TableIdent::new(namespace, name.to_string());
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("c", DataType::Decimal128(38, 10), true),
            Field::new("s", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(
                Decimal128Array::from(SCALED.to_vec())
                    .with_precision_and_scale(38, 10)
                    .expect("decimal(38,10)"),
            ),
            Arc::new(StringArray::from(TEXT.to_vec())),
        ],
    )
    .expect("seed batch");
    crate::write::append::append(catalog, &ident, vec![batch])
        .await
        .expect("append one data file");
    ident
}

async fn rows(catalog: &Arc<dyn Catalog>, ident: &TableIdent) -> Vec<(i32, String, String)> {
    let table = catalog.load_table(ident).await.expect("load table");
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["id", "c", "s"])
        .build()
        .expect("build scan")
        .to_arrow()
        .await
        .expect("scan to_arrow")
        .try_collect()
        .await
        .expect("collect scan batches");
    let mut out = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id Int32");
        let amounts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("c Decimal128");
        let texts = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("s Utf8");
        for row in 0..batch.num_rows() {
            out.push((
                ids.value(row),
                amounts.value_as_string(row),
                texts.value(row).to_string(),
            ));
        }
    }
    out.sort();
    out
}

async fn updated(column: &str, expr: &str) -> Vec<(&'static str, Vec<(i32, String, String)>)> {
    let mut out = Vec::new();
    for (tag, format) in FORMATS {
        let warehouse = TempDir::new().expect("temp warehouse");
        let catalog = memory_catalog(&warehouse).await;
        let ident = seeded_target(&catalog, "t", format).await;
        let spec = PredicateDmlSpec {
            target: ident.clone(),
            target_alias: "t".to_string(),
            selection_sql: "id = 1".to_string(),
            assignments: Some(vec![(column.to_string(), expr.to_string())]),
            case_insensitive: true,
            branch: None,
        };
        execute_predicate_dml(&SessionContext::new(), &catalog, &spec)
            .await
            .unwrap_or_else(|error| panic!("{tag} UPDATE SET {column} = {expr}: {error}"));
        out.push((tag, rows(&catalog, &ident).await));
    }
    out
}

fn expected(first_amount: &str, first_text: &str) -> Vec<(i32, String, String)> {
    vec![
        (1, first_amount.to_string(), first_text.to_string()),
        (2, "0.1234567899".to_string(), TEXT[1].to_string()),
        (
            3,
            "9999999999999999999999999999.9876543219".to_string(),
            TEXT[2].to_string(),
        ),
    ]
}

#[tokio::test]
async fn a_decimal_set_whose_scale_is_cut_leaves_the_unselected_rows_of_the_file_exact() {
    for (tag, got) in updated("c", "CAST(c AS DECIMAL(38,2))").await {
        assert_eq!(got, expected("10.0000000000", TEXT[0]), "{tag}");
    }
}

#[tokio::test]
async fn a_date_set_into_a_string_column_leaves_the_unselected_text_exact() {
    for (tag, got) in updated("s", "CAST('2026-02-01' AS DATE)").await {
        assert_eq!(got, expected("10.0000000000", "2026-02-01"), "{tag}");
    }
}

#[tokio::test]
async fn a_boolean_set_into_a_string_column_stores_its_text_and_keeps_the_unselected_rows() {
    for (tag, got) in updated("s", "true").await {
        assert_eq!(got, expected("10.0000000000", "true"), "{tag}");
    }
}
