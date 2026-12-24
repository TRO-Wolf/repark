// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder,
    Int32Builder, Int64Builder, RecordBatch, StringBuilder, StructArray,
    TimestampMicrosecondBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, SchemaRef, TimeUnit};
use datafusion::execution::context::SessionContext;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, NestedField, PrimitiveType, Schema,
    Struct, StructType, Type,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::{
    AvroWriterBuilder, FileWriter, FileWriterBuilder, OrcWriterBuilder, ParquetWriterBuilder,
};
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::IcebergCatalogProvider;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e37_79b9_7f4a_7c15)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound.max(1)).unwrap_or(1)).unwrap_or(0)
    }

    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

pub const FLOATS: [f64; 8] = [-1.5, -0.0, 0.0, 0.5, 1.1, 1.5, 3.25, f64::NAN];
pub const STRINGS: [&str; 8] = ["", "a", "ab", "abc", "abe", "b", "ba", "z"];
pub const MICROS: [i64; 5] = [0, 1_000_000, 1_500_000, 86_400_000_000, -1];

pub struct Bed {
    pub catalog: Arc<MemoryCatalog>,
    pub ident: TableIdent,
    pub version: FormatVersion,
    pub files: usize,
    pub steps: Vec<String>,
    pub deleted_by_position: Vec<(i64, i64, i64)>,
    pub deleted_by_equality: Vec<(Vec<i64>, i64)>,
    _warehouse: TempDir,
    next_id: i64,
}

fn base_schema() -> Schema {
    let st = StructType::new(vec![
        NestedField::optional(11, "a", Type::Primitive(PrimitiveType::Int)).into(),
        NestedField::optional(12, "t", Type::Primitive(PrimitiveType::String)).into(),
    ]);
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "i", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "f", Type::Primitive(PrimitiveType::Float)).into(),
            NestedField::optional(4, "d", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(
                5,
                "dec",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                }),
            )
            .into(),
            NestedField::optional(6, "dt", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(7, "ts", Type::Primitive(PrimitiveType::Timestamp)).into(),
            NestedField::optional(8, "s", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(9, "b", Type::Primitive(PrimitiveType::Boolean)).into(),
            NestedField::optional(10, "st", Type::Struct(st)).into(),
        ])
        .build()
        .expect("base schema")
}

fn column(rng: &mut Rng, field: &Field, rows: usize, first_id: i64) -> ArrayRef {
    let null = |rng: &mut Rng| field.is_nullable() && rng.chance(12);
    match field.data_type() {
        DataType::Int64 if field.name() == "id" => {
            let mut builder = Int64Builder::new();
            for row in 0..rows {
                builder.append_value(first_id + i64::try_from(row).unwrap_or(0));
            }
            Arc::new(builder.finish())
        }
        DataType::Int32 => {
            let mut builder = Int32Builder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(i32::try_from(rng.below(16)).unwrap_or(0) - 3);
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Int64 => {
            let mut builder = Int64Builder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else if rng.chance(3) {
                    builder.append_value(3_000_000_000);
                } else {
                    builder.append_value(i64::try_from(rng.below(16)).unwrap_or(0) - 3);
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Float32 => {
            let mut builder = Float32Builder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(*rng.pick(&FLOATS) as f32);
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Float64 => {
            let mut builder = Float64Builder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(*rng.pick(&FLOATS));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Decimal128(precision, scale) => {
            let mut builder = Decimal128Builder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(i128::try_from(rng.below(41)).unwrap_or(0) * 25 - 500);
                }
            }
            Arc::new(
                builder
                    .finish()
                    .with_precision_and_scale(*precision, *scale)
                    .expect("decimal type"),
            )
        }
        DataType::Date32 => {
            let mut builder = Date32Builder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(i32::try_from(rng.below(21)).unwrap_or(0));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let mut builder = TimestampMicrosecondBuilder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(*rng.pick(&MICROS));
                }
            }
            Arc::new(builder.finish().with_timezone_opt(zone.clone()))
        }
        DataType::Utf8 => {
            let mut builder = StringBuilder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(rng.pick(&STRINGS));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Boolean => {
            let mut builder = BooleanBuilder::new();
            for _ in 0..rows {
                if null(rng) {
                    builder.append_null();
                } else {
                    builder.append_value(rng.chance(50));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Struct(children) => struct_column(rng, children, rows, first_id),
        other => panic!("the bed has no generator for {other}"),
    }
}

fn struct_column(rng: &mut Rng, children: &Fields, rows: usize, first_id: i64) -> ArrayRef {
    let arrays: Vec<ArrayRef> = children
        .iter()
        .map(|child| column(rng, child, rows, first_id))
        .collect();
    let validity: Vec<bool> = (0..rows).map(|_| !rng.chance(8)).collect();
    Arc::new(
        StructArray::try_new(
            children.clone(),
            arrays,
            Some(datafusion::arrow::buffer::NullBuffer::from(validity)),
        )
        .expect("struct column"),
    )
}

fn batch(rng: &mut Rng, schema: SchemaRef, rows: usize, first_id: i64) -> RecordBatch {
    let columns = schema
        .fields()
        .iter()
        .map(|field| column(rng, field, rows, first_id))
        .collect();
    RecordBatch::try_new(schema, columns).expect("bed batch")
}

impl Bed {
    pub async fn create(seed: u64) -> Bed {
        let warehouse = TempDir::new().expect("warehouse");
        let path = warehouse.path().to_str().expect("utf-8").to_string();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path.clone())]),
            )
            .await
            .expect("catalog");
        let namespace = NamespaceIdent::new("diff".to_string());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .expect("namespace");
        let version = if seed.is_multiple_of(2) {
            FormatVersion::V2
        } else {
            FormatVersion::V3
        };
        let properties = HashMap::from([
            ("write.delete.mode".to_string(), "merge-on-read".to_string()),
            ("write.update.mode".to_string(), "merge-on-read".to_string()),
        ]);
        catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("t".to_string())
                    .location(format!("{path}/t"))
                    .schema(base_schema())
                    .properties(properties)
                    .format_version(version)
                    .build(),
            )
            .await
            .expect("create table");
        Bed {
            catalog: Arc::new(catalog),
            ident: TableIdent::new(namespace, "t".to_string()),
            version,
            files: 0,
            steps: vec![format!("create {version:?}")],
            deleted_by_position: Vec::new(),
            deleted_by_equality: Vec::new(),
            _warehouse: warehouse,
            next_id: 0,
        }
    }

    pub async fn table(&self) -> Table {
        self.catalog.load_table(&self.ident).await.expect("load")
    }

    pub async fn context(&self, target_partitions: usize) -> SessionContext {
        let config = datafusion::execution::config::SessionConfig::new()
            .with_target_partitions(target_partitions);
        let context = SessionContext::new_with_config(config);
        let provider = IcebergCatalogProvider::try_new(self.catalog.clone())
            .await
            .expect("catalog provider");
        context.register_catalog("c", Arc::new(provider));
        context
    }

    pub async fn append_files(&mut self, rng: &mut Rng, count: usize) {
        let table = self.table().await;
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow schema"));
        let mut files: Vec<DataFile> = Vec::new();
        for _ in 0..count {
            let rows = 1200 + rng.below(2400);
            let group = 150 + rng.below(450);
            let data = batch(rng, arrow.clone(), rows, self.next_id);
            self.next_id += i64::try_from(rows).unwrap_or(0);
            let location = format!(
                "{}/data/{}-diff.parquet",
                table.metadata().location(),
                uuid::Uuid::now_v7()
            );
            let output = table.file_io().new_output(location).expect("output");
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(group))
                .set_dictionary_enabled(rng.chance(50))
                .build();
            let mut writer = ParquetWriterBuilder::new(properties, schema.clone())
                .build(output)
                .await
                .expect("writer");
            writer.write(&data).await.expect("write");
            let mut builder = writer
                .close()
                .await
                .expect("close")
                .into_iter()
                .next()
                .expect("one data file");
            files.push(
                builder
                    .content(DataContentType::Data)
                    .partition_spec_id(0)
                    .partition(Struct::empty())
                    .build()
                    .expect("data file"),
            );
        }
        self.files += files.len();
        let tx = Transaction::new(&table);
        tx.fast_append()
            .add_data_files(files)
            .apply(tx)
            .expect("append")
            .commit(self.catalog.as_ref())
            .await
            .expect("commit append");
        self.steps.push(format!("append {count}"));
    }

    pub async fn evolve(&mut self, rng: &mut Rng) {
        let table = self.table().await;
        let tx = Transaction::new(&table);
        let mut update = tx.update_schema();
        let mut done = Vec::new();
        if rng.chance(60) {
            update = update.update_column("i", PrimitiveType::Long);
            done.push("i to long");
        }
        if rng.chance(60) {
            update = update.update_column("f", PrimitiveType::Double);
            done.push("f to double");
        }
        if rng.chance(60) {
            update = update.update_column(
                "dec",
                PrimitiveType::Decimal {
                    precision: 18,
                    scale: 2,
                },
            );
            done.push("dec to decimal(18,2)");
        }
        if rng.chance(70) {
            update = update.add_column("n", Type::Primitive(PrimitiveType::Long));
            done.push("add n");
        }
        if rng.chance(60) {
            update = update.rename_column("s", "s2");
            done.push("rename s to s2");
        }
        if done.is_empty() {
            return;
        }
        update
            .apply(tx)
            .expect("apply schema update")
            .commit(self.catalog.as_ref())
            .await
            .expect("commit schema update");
        self.steps.push(format!("evolve {}", done.join(", ")));
    }

    pub async fn delete_positions(&mut self, rng: &mut Rng) {
        let modulus = 7 + rng.below(9);
        let remainder = rng.below(modulus);
        let context = self.context(4).await;
        context
            .sql(&format!(
                "DELETE FROM c.diff.t WHERE id % {modulus} = {remainder}"
            ))
            .await
            .expect("plan delete")
            .collect()
            .await
            .expect("delete");
        self.steps
            .push(format!("delete id % {modulus} = {remainder}"));
        self.deleted_by_position.push((
            i64::try_from(modulus).unwrap_or(1),
            i64::try_from(remainder).unwrap_or(0),
            self.next_id,
        ));
    }

    #[allow(dead_code)]
    pub fn deleted(&self, id: i64) -> bool {
        self.deleted_by_position
            .iter()
            .any(|(modulus, remainder, below)| id < *below && id % modulus == *remainder)
            || self
                .deleted_by_equality
                .iter()
                .any(|(ids, below)| id < *below && ids.contains(&id))
    }

    #[allow(dead_code)]
    pub async fn drop_struct(&mut self) {
        let table = self.table().await;
        let tx = Transaction::new(&table);
        tx.update_schema()
            .delete_column("st")
            .apply(tx)
            .expect("apply schema update")
            .commit(self.catalog.as_ref())
            .await
            .expect("commit schema update");
        self.steps.push("drop st".to_string());
    }

    #[allow(dead_code)]
    pub async fn append_whole_file(&mut self, rng: &mut Rng, format: DataFileFormat) {
        let table = self.table().await;
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow schema"));
        let rows = 300 + rng.below(900);
        let data = batch(rng, arrow, rows, self.next_id);
        self.next_id += i64::try_from(rows).unwrap_or(0);
        let location = format!(
            "{}/data/{}-diff.{format}",
            table.metadata().location(),
            uuid::Uuid::now_v7()
        );
        let output = table.file_io().new_output(location).expect("output");
        let built = match format {
            DataFileFormat::Avro => {
                let mut writer = AvroWriterBuilder::new(schema.clone())
                    .build(output)
                    .await
                    .expect("avro writer");
                writer.write(&data).await.expect("write avro");
                writer.close().await.expect("close avro")
            }
            DataFileFormat::Orc => {
                let mut writer = OrcWriterBuilder::new(schema.clone())
                    .build(output)
                    .await
                    .expect("orc writer");
                writer.write(&data).await.expect("write orc");
                writer.close().await.expect("close orc")
            }
            other => panic!("the bed writes whole files as Avro or ORC, not {other}"),
        };
        let files: Vec<DataFile> = built
            .into_iter()
            .map(|mut builder| {
                builder
                    .content(DataContentType::Data)
                    .partition_spec_id(0)
                    .partition(Struct::empty())
                    .build()
                    .expect("data file")
            })
            .collect();
        self.files += files.len();
        let tx = Transaction::new(&table);
        tx.fast_append()
            .add_data_files(files)
            .apply(tx)
            .expect("append")
            .commit(self.catalog.as_ref())
            .await
            .expect("commit append");
        self.steps
            .push(format!("append one {format} file of {rows} rows"));
    }

    pub async fn delete_equality(&mut self, rng: &mut Rng) {
        let table = self.table().await;
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow"));
        let keys = batch(rng, arrow, 64, 0);
        let ids: Vec<i64> = (0..64)
            .map(|_| {
                i64::try_from(rng.below(usize::try_from(self.next_id.max(1)).unwrap_or(1)))
                    .unwrap_or(0)
            })
            .collect();
        self.commit_equality_delete(&table, keys, ids).await;
        self.steps.push("equality delete of 64 ids".to_string());
    }

    #[allow(dead_code)]
    pub async fn delete_equality_first_rows(&mut self, rng: &mut Rng, every: usize) {
        let table = self.table().await;
        let order: Vec<i64> = self
            .context(1)
            .await
            .sql("SELECT id FROM c.diff.t")
            .await
            .expect("plan the id read")
            .collect()
            .await
            .expect("read ids in planner order")
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .expect("id column")
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        let ids: Vec<i64> = order
            .iter()
            .enumerate()
            .filter(|(at, _)| *at < 2 || at % every.max(1) == 0)
            .map(|(_, id)| *id)
            .collect();
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow"));
        let keys = batch(rng, arrow, ids.len(), 0);
        let count = ids.len();
        self.commit_equality_delete(&table, keys, ids).await;
        self.steps.push(format!(
            "equality delete of the first two rows in planner order and every {every}th, {count} ids"
        ));
    }

    async fn commit_equality_delete(&mut self, table: &Table, keys: RecordBatch, ids: Vec<i64>) {
        let schema = table.metadata().current_schema().clone();
        let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone()).expect("config");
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
                iceberg::spec::DataFileFormat::Parquet,
            ),
        );
        let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
            .unpartitioned()
            .build(None)
            .await
            .expect("eq writer");
        self.deleted_by_equality.push((ids.clone(), self.next_id));
        let id_index = keys.schema().index_of("id").expect("id column");
        let mut columns = keys.columns().to_vec();
        columns[id_index] = Arc::new(datafusion::arrow::array::Int64Array::from(ids));
        let keys = RecordBatch::try_new(keys.schema(), columns).expect("keys");
        writer.write(keys).await.expect("write eq deletes");
        let files = writer.close().await.expect("close eq writer");
        let tx = Transaction::new(table);
        tx.row_delta()
            .add_deletes(files)
            .apply(tx)
            .expect("row delta")
            .commit(self.catalog.as_ref())
            .await
            .expect("commit eq deletes");
    }

    pub async fn evolve_partitioning_and_insert(&mut self, rng: &mut Rng) {
        let table = self.table().await;
        let tx = Transaction::new(&table);
        tx.update_partition_spec()
            .add_field("b")
            .apply(tx)
            .expect("spec update")
            .commit(self.catalog.as_ref())
            .await
            .expect("commit spec");
        let rows = 40 + rng.below(80);
        let context = self.context(2).await;
        let mut values = Vec::with_capacity(rows);
        for row in 0..rows {
            let id = self.next_id + i64::try_from(row).unwrap_or(0);
            let flag = match rng.below(3) {
                0 => "true",
                1 => "false",
                _ => "NULL",
            };
            values.push(format!("({id}, {flag})"));
        }
        self.next_id += i64::try_from(rows).unwrap_or(0);
        context
            .sql(&format!(
                "INSERT INTO c.diff.t (id, b) VALUES {}",
                values.join(", ")
            ))
            .await
            .expect("plan insert")
            .collect()
            .await
            .expect("insert");
        self.steps
            .push(format!("partition by b, insert {rows} rows"));
    }
}
