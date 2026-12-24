use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::DataFileFormat;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, TableIdent};
use parquet::file::properties::WriterProperties;
use repark_iceberg::catalog::{CatalogCaches, hadoop_catalog};

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "builds the equality-delete bench table; set ICE_EQ_WAREHOUSE and run with --ignored"]
async fn equality_deletes_remove_one_order_in_a_hundred() {
    let Ok(warehouse) = std::env::var("ICE_EQ_WAREHOUSE") else {
        return;
    };
    let namespace = setting("ICE_EQ_NAMESPACE", "mor_eq");
    let column = setting("ICE_EQ_COLUMN", "l_orderkey");
    let modulus: i64 = setting("ICE_EQ_MODULUS", "100").parse().expect("modulus");
    let remainder: i64 = setting("ICE_EQ_REMAINDER", "7").parse().expect("remainder");
    let catalog: Arc<dyn Catalog> = hadoop_catalog(
        &warehouse,
        Path::new(&warehouse),
        &CatalogCaches::disabled(),
        &HashMap::<String, String>::new(),
    )
    .await
    .expect("hadoop catalog");
    let ident = TableIdent::from_strs([namespace.as_str(), "lineitem"]).expect("ident");
    let table = catalog.load_table(&ident).await.expect("load table");
    let batches: Vec<RecordBatch> = table
        .scan()
        .select([column.as_str()])
        .build()
        .expect("scan")
        .to_arrow()
        .await
        .expect("read")
        .try_collect()
        .await
        .expect("collect");
    let mut keys = BTreeSet::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("a long key column");
        for row in 0..values.len() {
            if values.is_valid(row) && values.value(row).rem_euclid(modulus) == remainder {
                keys.insert(values.value(row));
            }
        }
    }
    let schema = table.metadata().current_schema().clone();
    let field_id = schema.field_by_name(&column).expect("key field").id;
    let config = EqualityDeleteWriterConfig::new(vec![field_id], schema.clone()).expect("config");
    let projected = Arc::new(
        iceberg::arrow::arrow_schema_to_schema(config.projected_arrow_schema_ref())
            .expect("projected schema"),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::builder().build(), projected),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).expect("locations"),
        DefaultFileNameGenerator::new(
            "eq".to_string(),
            Some(uuid::Uuid::now_v7().to_string()),
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
        .unpartitioned()
        .build(None)
        .await
        .expect("equality writer");
    let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow schema"));
    let key_index = arrow.index_of(&column).expect("key column");
    let columns = arrow
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if index == key_index {
                Arc::new(Int64Array::from(keys.iter().copied().collect::<Vec<_>>()))
                    as Arc<dyn Array>
            } else {
                datafusion::arrow::array::new_null_array(field.data_type(), keys.len())
            }
        })
        .collect();
    let rows = RecordBatch::try_new(arrow, columns).expect("delete rows");
    writer.write(rows).await.expect("write equality deletes");
    let files = writer.close().await.expect("close equality writer");
    let tx = Transaction::new(&table);
    tx.row_delta()
        .add_deletes(files)
        .apply(tx)
        .expect("row delta")
        .commit(catalog.as_ref())
        .await
        .expect("commit equality deletes");
    println!(
        "equality deletes: {} keys of {column} committed to {ident}",
        keys.len()
    );
}
