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

use arrow_array::{ArrayRef, Decimal128Array, Int32Array, ListArray, RecordBatch, StructArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{Field, Fields, Schema as ArrowSchema};
use parquet::file::properties::WriterProperties;
use repark_iceberg_error::ErrorKind;
use repark_iceberg_format::arrow::schema_to_arrow_schema;
use repark_iceberg_format::spec::{MetricsConfig, NestedField, PrimitiveType, Schema, Type};
use repark_iceberg_io::FileIO;
use tempfile::TempDir;

use super::check_fixed_length_decimals;
use crate::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, FileNameGenerator, LocationGenerator,
};
use crate::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};

const TEN_POW_38: i128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

fn decimals(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .expect("decimal type"),
    )
}

fn batch_of(name: &str, column: ArrayRef) -> RecordBatch {
    let schema = ArrowSchema::new(vec![Field::new(name, column.data_type().clone(), true)]);
    RecordBatch::try_new(Arc::new(schema), vec![column]).expect("batch")
}

#[test]
fn test_out_of_precision_38_digit_value_is_refused_with_column_and_type() {
    let batch = batch_of("d", decimals(vec![Some(0), Some(TEN_POW_38)], 38, 0));
    let error = check_fixed_length_decimals(&batch).expect_err("a 39-digit value is refused");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error.message().contains(
            "Cannot write value as decimal(38,0), too large: 100000000000000000000000000000000000000"
        ),
        "{error}"
    );
    assert!(error.message().contains("column d"), "{error}");
}

#[test]
fn test_negative_out_of_precision_value_is_refused_at_scale() {
    let batch = batch_of(
        "amount",
        decimals(vec![Some(-TEN_POW_38 + 1), Some(-TEN_POW_38)], 38, 38),
    );
    let error =
        check_fixed_length_decimals(&batch).expect_err("a negative 39-digit value is refused");
    assert!(
        error
            .message()
            .contains("decimal(38,38), too large: -1.00000000000000000000000000000000000000"),
        "{error}"
    );
    assert!(error.message().contains("column amount"), "{error}");
}

#[test]
fn test_precision_maxima_pass() {
    for (precision, limit) in [
        (38_u8, TEN_POW_38),
        (19, 10_i128.pow(19)),
        (20, 10_i128.pow(20)),
    ] {
        let batch = batch_of(
            "d",
            decimals(vec![Some(limit - 1), Some(1 - limit), None], precision, 2),
        );
        check_fixed_length_decimals(&batch).expect("a value at the precision maximum is written");
    }
}

#[test]
fn test_precision_19_refuses_twenty_digits() {
    let batch = batch_of("d", decimals(vec![Some(10_i128.pow(19))], 19, 4));
    let error =
        check_fixed_length_decimals(&batch).expect_err("decimal(19,4) is a fixed-length column");
    assert!(error.message().contains("decimal(19,4)"), "{error}");
}

#[test]
fn test_long_and_int_backed_precisions_are_not_checked() {
    for (precision, scale) in [(10_u8, 2_i8), (18, 4), (9, 0)] {
        let batch = batch_of("d", decimals(vec![Some(TEN_POW_38 - 1)], precision, scale));
        check_fixed_length_decimals(&batch)
            .expect("precision 18 and below keeps the statistics-only check");
    }
}

#[test]
fn test_null_slot_holding_an_out_of_range_value_is_ignored() {
    let values = Decimal128Array::new(
        ScalarBuffer::from(vec![1_i128, TEN_POW_38]),
        Some(NullBuffer::from(vec![true, false])),
    )
    .with_precision_and_scale(38, 0)
    .expect("decimal type");
    let batch = batch_of("d", Arc::new(values));
    check_fixed_length_decimals(&batch).expect("a null slot carries no value");
}

#[test]
fn test_nested_struct_and_list_values_are_checked() {
    let child = decimals(vec![Some(TEN_POW_38)], 38, 0);
    let fields = Fields::from(vec![Field::new("inner", child.data_type().clone(), true)]);
    let parent = StructArray::new(fields, vec![child], None);
    let error = check_fixed_length_decimals(&batch_of("s", Arc::new(parent)))
        .expect_err("a struct field is checked");
    assert!(error.message().contains("column s"), "{error}");

    let element = decimals(vec![Some(1), Some(-TEN_POW_38)], 38, 0);
    let item = Arc::new(Field::new("element", element.data_type().clone(), true));
    let list = ListArray::new(item, OffsetBuffer::new(vec![0, 2].into()), element, None);
    let error = check_fixed_length_decimals(&batch_of("l", Arc::new(list)))
        .expect_err("a list element is checked");
    assert!(error.message().contains("column l"), "{error}");
}

async fn write_with_metrics(
    property: (&str, &str),
    column_id: i32,
) -> repark_iceberg_error::Result<()> {
    let temp_dir = TempDir::new().expect("temp dir");
    let file_io = FileIO::new_with_fs();
    let location = DefaultLocationGenerator::with_data_location(
        temp_dir.path().to_str().expect("utf-8 path").to_string(),
    );
    let names = DefaultFileNameGenerator::new(
        "t".to_string(),
        None,
        repark_iceberg_format::spec::DataFileFormat::Parquet,
    );
    let mut fields =
        vec![NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into()];
    for id in 2..column_id {
        fields.push(
            NestedField::optional(id, format!("c{id}"), Type::Primitive(PrimitiveType::Int)).into(),
        );
    }
    fields.push(
        NestedField::optional(
            column_id,
            "d",
            Type::Primitive(PrimitiveType::Decimal {
                precision: 38,
                scale: 0,
            }),
        )
        .into(),
    );
    let schema = Arc::new(
        Schema::builder()
            .with_fields(fields)
            .build()
            .expect("schema"),
    );
    let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).expect("arrow schema"));
    let mut columns: Vec<ArrayRef> = (1..column_id)
        .map(|_| Arc::new(Int32Array::from(vec![Some(1), Some(2)])) as ArrayRef)
        .collect();
    columns.push(decimals(vec![Some(1), Some(TEN_POW_38)], 38, 0));
    let batch = RecordBatch::try_new(arrow_schema, columns).expect("batch");
    let properties = HashMap::from([(property.0.to_string(), property.1.to_string())]);
    let metrics = MetricsConfig::from_properties(&properties).expect("metrics config");
    let output =
        file_io.new_output(location.generate_location(None, &names.generate_file_name()))?;
    let mut writer = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema)
        .with_metrics_config(metrics)
        .build(output)
        .await?;
    writer.write(&batch).await?;
    writer.close().await.map(|_| ())
}

#[tokio::test]
async fn test_parquet_writer_refuses_under_every_metrics_mode_and_column_position() {
    let default = "write.metadata.metrics.default";
    let column = "write.metadata.metrics.column.d";
    for (property, column_id) in [
        ((default, "none"), 2),
        ((default, "counts"), 2),
        ((default, "full"), 2),
        ((default, "truncate(16)"), 101),
        ((column, "none"), 150),
        ((column, "counts"), 2),
    ] {
        let error = write_with_metrics(property, column_id)
            .await
            .expect_err("the parquet writer refuses a 39-digit decimal");
        assert!(
            error
                .message()
                .contains("Cannot write value as decimal(38,0), too large"),
            "{property:?} at column {column_id}: {error}"
        );
    }
}
