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

use arrow_array::builder::{MapBuilder, PrimitiveBuilder, StringBuilder};
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int32Array, Int64Array, LargeBinaryArray, ListArray, MapArray,
    RecordBatch, StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampNanosecondArray,
};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use repark_iceberg_error::Result;
use repark_iceberg_format::arrow::{UTC_TIME_ZONE, arrow_schema_to_schema, schema_to_arrow_schema};
use repark_iceberg_format::spec::{
    DataFileFormat, ListType, Literal, MapType, NestedField, NestedFieldRef, PartitionKey,
    PartitionSpec, PrimitiveType, Schema, Struct, Transform, Type, UnboundPartitionField,
};
use repark_iceberg_io::FileIO;
use tempfile::TempDir;
use uuid::Uuid;

use super::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, FileNameGenerator, LocationGenerator,
};
use super::rolling_writer::RollingFileWriterBuilder;
use super::{
    FileWriter, FileWriterBuilder, ParquetWriterBuilder, parquet_compression_from_properties,
};
use crate::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use crate::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use crate::writer::base_writer::position_delete_writer::{
    PositionDeleteFileWriterBuilder, PositionDeleteWriterConfig, position_delete_writer_properties,
};
use crate::writer::{IcebergWriter, IcebergWriterBuilder};

fn repark_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "p", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(3, "v", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

fn all_types_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "boolean", Type::Primitive(PrimitiveType::Boolean)).into(),
            NestedField::optional(2, "int", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "long", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(4, "float", Type::Primitive(PrimitiveType::Float)).into(),
            NestedField::optional(5, "double", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(
                6,
                "decimal",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 5,
                }),
            )
            .into(),
            NestedField::optional(7, "date", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(8, "time", Type::Primitive(PrimitiveType::Time)).into(),
            NestedField::optional(9, "timestamp", Type::Primitive(PrimitiveType::Timestamp)).into(),
            NestedField::optional(
                10,
                "timestamptz",
                Type::Primitive(PrimitiveType::Timestamptz),
            )
            .into(),
            NestedField::optional(
                11,
                "timestamp_ns",
                Type::Primitive(PrimitiveType::TimestampNs),
            )
            .into(),
            NestedField::optional(
                12,
                "timestamptz_ns",
                Type::Primitive(PrimitiveType::TimestamptzNs),
            )
            .into(),
            NestedField::optional(13, "string", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(14, "uuid", Type::Primitive(PrimitiveType::Uuid)).into(),
            NestedField::optional(15, "fixed", Type::Primitive(PrimitiveType::Fixed(10))).into(),
            NestedField::optional(16, "binary", Type::Primitive(PrimitiveType::Binary)).into(),
            NestedField::optional(
                17,
                "list",
                Type::List(ListType::new(NestedFieldRef::new(NestedField::optional(
                    18,
                    "element",
                    Type::Primitive(PrimitiveType::Long),
                )))),
            )
            .into(),
            NestedField::optional(
                19,
                "map",
                Type::Map(MapType::new(
                    NestedFieldRef::new(NestedField::required(
                        20,
                        "key",
                        Type::Primitive(PrimitiveType::String),
                    )),
                    NestedFieldRef::new(NestedField::optional(
                        21,
                        "value",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                )),
            )
            .into(),
            NestedField::optional(
                22,
                "struct",
                Type::Struct(repark_iceberg_format::spec::StructType::new(vec![
                    NestedFieldRef::new(NestedField::optional(
                        23,
                        "a",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                    NestedFieldRef::new(NestedField::optional(
                        24,
                        "b",
                        Type::Primitive(PrimitiveType::String),
                    )),
                ])),
            )
            .into(),
        ])
        .build()
        .unwrap()
}

fn all_types_batch(arrow_schema: &ArrowSchemaRef) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
        Arc::new(Int32Array::from(vec![Some(1), None])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
        Arc::new(Float32Array::from(vec![Some(0.5), None])) as ArrayRef,
        Arc::new(Float64Array::from(vec![Some(0.5), None])) as ArrayRef,
        Arc::new(
            Decimal128Array::from(vec![Some(1), None])
                .with_precision_and_scale(10, 5)
                .unwrap(),
        ) as ArrayRef,
        Arc::new(Date32Array::from(vec![Some(0), None])) as ArrayRef,
        Arc::new(Time64MicrosecondArray::from(vec![Some(0), None])) as ArrayRef,
        Arc::new(TimestampMicrosecondArray::from(vec![Some(0), None])) as ArrayRef,
        Arc::new(TimestampMicrosecondArray::from(vec![Some(0), None]).with_timezone(UTC_TIME_ZONE))
            as ArrayRef,
        Arc::new(TimestampNanosecondArray::from(vec![Some(0), None])) as ArrayRef,
        Arc::new(TimestampNanosecondArray::from(vec![Some(0), None]).with_timezone(UTC_TIME_ZONE))
            as ArrayRef,
        Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![Some(Uuid::from_u128(0).as_bytes().to_vec()), None].into_iter(),
                16,
            )
            .unwrap(),
        ) as ArrayRef,
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![Some(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]), None].into_iter(),
                10,
            )
            .unwrap(),
        ) as ArrayRef,
        Arc::new(LargeBinaryArray::from_opt_vec(vec![Some(b"one"), None])) as ArrayRef,
        Arc::new({
            let parts = ListArray::from_iter_primitive::<Int64Type, _, _>(
                (0..2).map(|_| Some(vec![Some(7)])),
            )
            .into_parts();
            let field = match arrow_schema.field(16).data_type() {
                DataType::List(field) => field.clone(),
                _ => unreachable!(),
            };
            ListArray::new(field, parts.1, parts.2, parts.3)
        }) as ArrayRef,
        Arc::new({
            let mut builder = MapBuilder::new(
                None,
                StringBuilder::new(),
                PrimitiveBuilder::<Int64Type>::new(),
            );
            for _ in 0..2 {
                builder.keys().append_value("k");
                builder.values().append_value(9);
                builder.append(true).unwrap();
            }
            let (_, offsets, entries, nulls, ordered) = builder.finish().into_parts();
            let map_field = match arrow_schema.field(17).data_type() {
                DataType::Map(field, _) => field.clone(),
                _ => unreachable!(),
            };
            let entry_fields = match map_field.data_type() {
                DataType::Struct(fields) => fields.clone(),
                _ => unreachable!(),
            };
            let entries = StructArray::new(
                entry_fields,
                entries.columns().to_vec(),
                entries.nulls().cloned(),
            );
            MapArray::new(map_field, offsets, entries, nulls, ordered)
        }) as ArrayRef,
        Arc::new({
            let struct_fields = match arrow_schema.field(18).data_type() {
                DataType::Struct(fields) => fields.clone(),
                _ => unreachable!(),
            };
            StructArray::new(
                struct_fields,
                vec![
                    Arc::new(Int32Array::from(vec![Some(5), None])) as ArrayRef,
                    Arc::new(StringArray::from(vec![Some("s"), None])) as ArrayRef,
                ],
                None,
            )
        }) as ArrayRef,
    ];
    RecordBatch::try_new(arrow_schema.clone(), columns).unwrap()
}

fn footer_key_values(path: &str) -> Vec<KeyValue> {
    let file = std::fs::File::open(path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .cloned()
        .unwrap_or_default()
}

async fn write_repark_file(dir: &TempDir, id_start: i64) -> (String, u64) {
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("probe".to_string(), None, DataFileFormat::Parquet);
    let schema = Arc::new(repark_schema());
    let compression = parquet_compression_from_properties(&HashMap::new()).unwrap();
    let props = WriterProperties::builder()
        .set_compression(compression)
        .build();
    let parquet_builder = ParquetWriterBuilder::new(props, schema.clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        file_io,
        location_gen,
        file_name_gen,
    );
    let spec = PartitionSpec::builder(repark_schema())
        .with_spec_id(0)
        .add_unbound_field(
            UnboundPartitionField::builder()
                .source_id(2)
                .name("p".to_string())
                .transform(Transform::Identity)
                .build(),
        )
        .unwrap()
        .build()
        .unwrap();
    let key = PartitionKey::new(
        spec,
        schema.clone(),
        Struct::from_iter([Some(Literal::int(1))]),
    )
    .unwrap();
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(Some(key))
        .await
        .unwrap();
    let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(arrow_schema, vec![
        Arc::new(Int64Array::from_iter_values(id_start..id_start + 50)) as ArrayRef,
        Arc::new(Int32Array::from_value(1, 50)) as ArrayRef,
        Arc::new(StringArray::from(vec!["xxxxxxxxxxxxxxxxxxxx"; 50])) as ArrayRef,
    ])
    .unwrap();
    writer.write(batch).await.unwrap();
    let files = writer.close().await.unwrap();
    assert_eq!(files.len(), 1);
    (
        files[0].file_path().to_string(),
        files[0].file_size_in_bytes(),
    )
}

#[tokio::test]
async fn footer_key_values_match_java() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let (path, _) = write_repark_file(&dir, 200).await;
    let key_values = footer_key_values(&path);
    let keys: Vec<&str> = key_values.iter().map(|kv| kv.key.as_str()).collect();
    assert_eq!(
        keys,
        vec![super::parquet_footer::ICEBERG_SCHEMA_META_KEY],
        "the parquet footer must carry exactly the key-values Java's writer emits"
    );
    let parsed: Schema = serde_json::from_str(key_values[0].value.as_deref().unwrap()).unwrap();
    assert_eq!(
        parsed.as_struct().fields(),
        repark_schema().as_struct().fields()
    );
    Ok(())
}

#[tokio::test]
async fn footer_iceberg_schema_round_trips_all_types() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("all".to_string(), None, DataFileFormat::Parquet);
    let schema = Arc::new(all_types_schema());
    let output_file = file_io
        .new_output(location_gen.generate_location(None, &file_name_gen.generate_file_name()))?;
    let path = output_file.location().to_string();
    let mut writer = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone())
        .build(output_file)
        .await?;
    let arrow_schema: ArrowSchemaRef = Arc::new(schema.as_ref().try_into().unwrap());
    let batch = all_types_batch(&arrow_schema);
    writer.write(&batch).await?;
    let files = writer.close().await?;
    assert_eq!(files.len(), 1);
    let key_values = footer_key_values(&path);
    assert_eq!(key_values.len(), 1);
    assert_eq!(
        key_values[0].key,
        super::parquet_footer::ICEBERG_SCHEMA_META_KEY
    );
    let parsed: Schema = serde_json::from_str(key_values[0].value.as_deref().unwrap()).unwrap();
    assert_eq!(
        parsed.as_struct().fields(),
        all_types_schema().as_struct().fields()
    );
    Ok(())
}

#[tokio::test]
async fn all_types_values_round_trip_without_arrow_schema() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("all".to_string(), None, DataFileFormat::Parquet);
    let schema = Arc::new(all_types_schema());
    let output_file = file_io
        .new_output(location_gen.generate_location(None, &file_name_gen.generate_file_name()))?;
    let mut writer = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema)
        .build(output_file)
        .await?;
    let arrow_schema: ArrowSchemaRef = Arc::new((&all_types_schema()).try_into().unwrap());
    let batch = all_types_batch(&arrow_schema);
    writer.write(&batch).await?;
    let files = writer.close().await?;
    assert_eq!(files.len(), 1);
    let data_file = files
        .into_iter()
        .next()
        .unwrap()
        .content(repark_iceberg_format::spec::DataContentType::Data)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .build()
        .unwrap();
    crate::writer::tests::check_parquet_data_file(&file_io, &data_file, &batch).await;
    Ok(())
}

#[tokio::test]
async fn repark_shape_file_size_matches_java_scale() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let (_, size) = write_repark_file(&dir, 200).await;
    assert!(
        size < 1300,
        "the 50-row RePark shape must land near the Java writer's ~1150 B, not {size} B"
    );
    Ok(())
}

#[tokio::test]
async fn rolled_files_from_one_builder_have_identical_bytes() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("rolled".to_string(), None, DataFileFormat::Parquet);
    let schema = Arc::new(repark_schema());
    let builder = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone());
    let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(arrow_schema, vec![
        Arc::new(Int64Array::from_iter_values(200..250)) as ArrayRef,
        Arc::new(Int32Array::from_value(1, 50)) as ArrayRef,
        Arc::new(StringArray::from(vec!["xxxxxxxxxxxxxxxxxxxx"; 50])) as ArrayRef,
    ])
    .unwrap();
    let mut paths = vec![];
    for _ in 0..2 {
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;
        let path = output_file.location().to_string();
        let mut writer = builder.build(output_file).await?;
        writer.write(&batch).await?;
        writer.close().await?;
        paths.push(path);
    }
    assert_eq!(
        std::fs::read(&paths[0]).unwrap(),
        std::fs::read(&paths[1]).unwrap(),
        "files rolled from one writer builder must be byte-identical"
    );
    Ok(())
}

#[tokio::test]
async fn position_delete_footer_carries_delete_type() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("pos-del".to_string(), None, DataFileFormat::Parquet);
    let config = PositionDeleteWriterConfig::new()?;
    let parquet_builder =
        ParquetWriterBuilder::new(position_delete_writer_properties(), config.schema().clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        file_io,
        location_gen,
        file_name_gen,
    );
    let mut writer = PositionDeleteFileWriterBuilder::new(rolling, config.clone())
        .unpartitioned()
        .build(None)
        .await?;
    let batch = RecordBatch::try_new(config.arrow_schema().clone(), vec![
        Arc::new(StringArray::from(vec!["file-a.parquet"])) as ArrayRef,
        Arc::new(Int64Array::from(vec![4])) as ArrayRef,
    ])?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    assert_eq!(files.len(), 1);
    let key_values = footer_key_values(files[0].file_path());
    assert_eq!(key_values.len(), 2);
    assert_eq!(
        key_values[0].key,
        super::parquet_footer::DELETE_TYPE_META_KEY
    );
    assert_eq!(key_values[0].value.as_deref(), Some("position"));
    assert_eq!(
        key_values[1].key,
        super::parquet_footer::ICEBERG_SCHEMA_META_KEY
    );
    Ok(())
}

#[tokio::test]
async fn equality_delete_footer_carries_delete_type() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("eq-del".to_string(), None, DataFileFormat::Parquet);
    let schema = Arc::new(repark_schema());
    let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone())?;
    let parquet_builder = ParquetWriterBuilder::new(
        super::equality_delete_writer_properties(),
        Arc::new(arrow_schema_to_schema(config.projected_arrow_schema_ref())?),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        file_io,
        location_gen,
        file_name_gen,
    );
    let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
        .unpartitioned()
        .build(None)
        .await?;
    let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(arrow_schema, vec![
        Arc::new(Int64Array::from(vec![7])) as ArrayRef,
        Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
    ])?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    assert_eq!(files.len(), 1);
    let key_values = footer_key_values(files[0].file_path());
    assert_eq!(key_values.len(), 2);
    assert_eq!(
        key_values[0].key,
        super::parquet_footer::DELETE_TYPE_META_KEY
    );
    assert_eq!(key_values[0].value.as_deref(), Some("equality"));
    assert_eq!(
        key_values[1].key,
        super::parquet_footer::ICEBERG_SCHEMA_META_KEY
    );
    Ok(())
}

const JAVA_POS_DELETE_SCHEMA_JSON: &str = "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":2147483546,\"name\":\"file_path\",\"required\":true,\"type\":\"string\",\"doc\":\"Path of a file in which a deleted row is stored\"},{\"id\":2147483545,\"name\":\"pos\",\"required\":true,\"type\":\"long\",\"doc\":\"Ordinal position of a deleted row in the data file\"}]}";

#[tokio::test]
async fn position_delete_footer_matches_java_layout() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let file_io = FileIO::new_with_fs();
    let location_gen =
        DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string());
    let file_name_gen =
        DefaultFileNameGenerator::new("pos-del".to_string(), None, DataFileFormat::Parquet);
    let config = PositionDeleteWriterConfig::new()?;
    let parquet_builder =
        ParquetWriterBuilder::new(position_delete_writer_properties(), config.schema().clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        file_io,
        location_gen,
        file_name_gen,
    );
    let mut writer = PositionDeleteFileWriterBuilder::new(rolling, config.clone())
        .unpartitioned()
        .build(None)
        .await?;
    let batch = RecordBatch::try_new(config.arrow_schema().clone(), vec![
        Arc::new(StringArray::from(vec!["data-file.parquet"; 25])) as ArrayRef,
        Arc::new(Int64Array::from_iter_values((0..25).map(|pos| pos * 2))) as ArrayRef,
    ])?;
    writer.write(batch).await?;
    let files = writer.close().await?;
    assert_eq!(files.len(), 1);

    let reader = SerializedFileReader::new(std::fs::File::open(files[0].file_path())?).unwrap();
    let file_metadata = reader.metadata().file_metadata();
    assert_eq!(
        file_metadata.schema_descr().root_schema().name(),
        "table",
        "the parquet schema root carries Java's message name"
    );

    let key_values = file_metadata
        .key_value_metadata()
        .cloned()
        .unwrap_or_default();
    let iceberg_schema = key_values
        .iter()
        .find(|kv| kv.key == super::parquet_footer::ICEBERG_SCHEMA_META_KEY)
        .and_then(|kv| kv.value.as_deref())
        .expect("iceberg.schema must be present");
    assert_eq!(
        iceberg_schema, JAVA_POS_DELETE_SCHEMA_JSON,
        "the schema key-value matches Java's MetadataColumns byte-for-byte"
    );
    assert_eq!(iceberg_schema.len(), 287);

    let row_group = reader.metadata().row_group(0);
    let path_column = row_group.column(0);
    assert!(
        path_column.dictionary_page_offset().is_some(),
        "file_path stays dictionary-encoded, as parquet-mr writes it"
    );
    let pos_column = row_group.column(1);
    assert!(
        pos_column.dictionary_page_offset().is_none(),
        "pos carries no dictionary page, as parquet-mr writes INT64 columns"
    );
    let pos_encodings: Vec<parquet::basic::Encoding> = pos_column.encodings().collect();
    assert!(
        !pos_encodings.contains(&parquet::basic::Encoding::RLE_DICTIONARY)
            && !pos_encodings.contains(&parquet::basic::Encoding::PLAIN_DICTIONARY),
        "pos is not dictionary-encoded: {pos_encodings:?}"
    );
    assert!(pos_encodings.contains(&parquet::basic::Encoding::PLAIN));
    Ok(())
}

const SPARK_M_DEFAULT_SCHEMA_JSON: &str = "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"},{\"id\":2,\"name\":\"s\",\"required\":true,\"type\":\"string\"},{\"id\":3,\"name\":\"d\",\"required\":true,\"type\":\"double\"},{\"id\":4,\"name\":\"st\",\"required\":true,\"type\":{\"type\":\"struct\",\"fields\":[{\"id\":6,\"name\":\"a\",\"required\":true,\"type\":\"string\"},{\"id\":7,\"name\":\"b\",\"required\":true,\"type\":\"int\"}]}},{\"id\":5,\"name\":\"xs\",\"required\":true,\"type\":{\"type\":\"list\",\"element-id\":8,\"element\":\"int\",\"element-required\":true}}]}";

const JAVA_NESTED_SCHEMA_JSON: &str = "{\"type\":\"struct\",\"schema-id\":0,\"identifier-field-ids\":[1,2],\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"},{\"id\":2,\"name\":\"key_col\",\"required\":true,\"type\":\"string\",\"doc\":\"the key\"},{\"id\":3,\"name\":\"tags\",\"required\":false,\"type\":{\"type\":\"list\",\"element-id\":4,\"element\":\"string\",\"element-required\":false}},{\"id\":5,\"name\":\"props\",\"required\":false,\"type\":{\"type\":\"map\",\"key-id\":6,\"key\":\"string\",\"value-id\":7,\"value\":{\"type\":\"struct\",\"fields\":[{\"id\":9,\"name\":\"a\",\"required\":false,\"type\":\"int\"}]},\"value-required\":false}},{\"id\":8,\"name\":\"n\",\"required\":true,\"type\":\"int\",\"initial-default\":0}]}";

fn spark_m_default_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "s", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "d", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::required(
                4,
                "st",
                Type::Struct(repark_iceberg_format::spec::StructType::new(vec![
                    NestedField::required(6, "a", Type::Primitive(PrimitiveType::String)).into(),
                    NestedField::required(7, "b", Type::Primitive(PrimitiveType::Int)).into(),
                ])),
            )
            .into(),
            NestedField::required(
                5,
                "xs",
                Type::List(ListType::new(NestedFieldRef::new(
                    NestedField::list_element(8, Type::Primitive(PrimitiveType::Int), true),
                ))),
            )
            .into(),
        ])
        .build()
        .unwrap()
}

fn nested_doc_default_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_identifier_field_ids([1, 2])
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "key_col", Type::Primitive(PrimitiveType::String))
                .with_doc("the key")
                .into(),
            NestedField::optional(
                3,
                "tags",
                Type::List(ListType::new(NestedFieldRef::new(
                    NestedField::list_element(4, Type::Primitive(PrimitiveType::String), false),
                ))),
            )
            .into(),
            NestedField::optional(
                5,
                "props",
                Type::Map(MapType::new(
                    NestedFieldRef::new(NestedField::map_key_element(
                        6,
                        Type::Primitive(PrimitiveType::String),
                    )),
                    NestedFieldRef::new(NestedField::map_value_element(
                        7,
                        Type::Struct(repark_iceberg_format::spec::StructType::new(vec![
                            NestedField::optional(9, "a", Type::Primitive(PrimitiveType::Int))
                                .into(),
                        ])),
                        false,
                    )),
                )),
            )
            .into(),
            NestedField::required(8, "n", Type::Primitive(PrimitiveType::Int))
                .with_initial_default(Literal::int(0))
                .into(),
        ])
        .build()
        .unwrap()
}

#[test]
fn iceberg_schema_json_matches_java_nested_key_order() {
    let oracle = super::parquet_footer::java_ordered_schema_json(&spark_m_default_schema())
        .expect("schema serializes");
    assert_eq!(
        oracle, SPARK_M_DEFAULT_SCHEMA_JSON,
        "the footer schema kv must equal the Spark oracle file's iceberg.schema byte-for-byte"
    );
    let nested = super::parquet_footer::java_ordered_schema_json(&nested_doc_default_schema())
        .expect("schema serializes");
    assert_eq!(
        nested, JAVA_NESTED_SCHEMA_JSON,
        "map, doc, identifier-field-ids and initial-default must serialize in Java's key order"
    );
}
