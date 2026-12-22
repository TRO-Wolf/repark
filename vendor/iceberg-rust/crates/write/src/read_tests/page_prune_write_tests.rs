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

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Schema as ArrowSchema};
use parquet::file::properties::WriterProperties;
use repark_iceberg_format::expr::Reference;
use repark_iceberg_format::puffin::PuffinReader;
use repark_iceberg_format::spec::{
    DataContentType, DataFileFormat, Datum, NestedField, PrimitiveType, Type,
};
use repark_iceberg_io::FileIO;
use repark_iceberg_read::arrow::page_prune_fixture::*;
use repark_iceberg_read::scan::FileScanTaskDeleteFile;

use crate::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use crate::writer::base_writer::deletion_vector_writer::DVFileWriter;
use crate::writer::file_writer::ParquetWriterBuilder;
use crate::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use crate::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use crate::writer::{IcebergWriter, IcebergWriterBuilder};

async fn write_dv_delete_file(
    file_io: &FileIO,
    path: &str,
    data_path: &str,
    positions: &[u64],
) -> FileScanTaskDeleteFile {
    let output = file_io.new_output(path).expect("dv output");
    let mut writer = DVFileWriter::new(output).unpartitioned();
    for position in positions {
        writer
            .delete(data_path, *position, None)
            .expect("dv delete");
    }
    writer.close().await.expect("dv close");
    let input = file_io.new_input(path).expect("dv input");
    let puffin_reader = PuffinReader::new(input);
    let footer = puffin_reader.file_metadata().await.expect("dv footer");
    let blob = footer.blobs().first().expect("dv blob");
    FileScanTaskDeleteFile {
        file_path: path.to_string(),
        file_size_in_bytes: std::fs::metadata(path).expect("stat").len(),
        file_type: DataContentType::PositionDeletes,
        partition_spec_id: 0,
        equality_ids: None,
        file_format: DataFileFormat::Puffin,
        referenced_data_file: Some(data_path.to_string()),
        content_offset: Some(i64::try_from(blob.offset()).expect("offset")),
        content_size_in_bytes: Some(i64::try_from(blob.length()).expect("length")),
        record_count: Some(positions.len() as u64),
    }
}

#[tokio::test]
async fn w_data_file_writer_emits_column_and_offset_index() {
    let tmp = tmpdir();
    let file_io = FileIO::new_with_fs();
    let location_gen = DefaultLocationGenerator::with_data_location(
        tmp.path().to_str().expect("utf8").to_string(),
    );
    let file_name_gen =
        DefaultFileNameGenerator::new("w".to_string(), None, DataFileFormat::Parquet);
    let schema = iceberg_schema(vec![
        NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)),
        NestedField::required(2, "s", Type::Primitive(PrimitiveType::String)),
    ]);
    let parquet_builder =
        ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        file_io.clone(),
        location_gen,
        file_name_gen,
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .unpartitioned()
        .build(None)
        .await
        .expect("writer");
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        field("id", DataType::Int32, false, 1),
        field("s", DataType::Utf8, false, 2),
    ]));
    let batch = RecordBatch::try_new(arrow_schema, vec![
        Arc::new(Int32Array::from((0..400).collect::<Vec<i32>>())) as ArrayRef,
        Arc::new(StringArray::from(
            (0..400).map(|i| format!("v{i}")).collect::<Vec<String>>(),
        )) as ArrayRef,
    ])
    .expect("batch");
    writer.write(batch).await.expect("write");
    let data_files = writer.close().await.expect("close");
    assert_eq!(data_files.len(), 1);
    let metadata = file_metadata(&data_files[0].file_path);
    let column_index = metadata.column_index().expect("column index");
    let offset_index = metadata.offset_index().expect("offset index");
    assert_eq!(column_index.len(), metadata.num_row_groups());
    assert_eq!(offset_index.len(), metadata.num_row_groups());
    for group in 0..metadata.num_row_groups() {
        let columns = metadata.row_group(group).columns().len();
        assert_eq!(column_index[group].len(), columns);
        assert_eq!(offset_index[group].len(), columns);
    }
}

#[tokio::test]
async fn d_deletion_vector_inside_kept_and_skipped_pages() {
    let tmp = tmpdir();
    let data_path = path(&tmp, "data.parquet");
    let dv_path = path(&tmp, "deletes.puffin");
    let ids: Vec<i32> = (0..ROWS as i32).collect();
    write_id_pages(&data_path, &ids);
    let schema = id_schema();
    let predicate = bound(
        &schema,
        Reference::new("id").greater_than_or_equal_to(Datum::int(256)),
    );
    let file_io = FileIO::new_with_fs();
    let delete = write_dv_delete_file(&file_io, &dv_path, &data_path, &[5, 100, 300, 500]).await;
    let t = with_deletes(task(&data_path, schema, &[1], Some(predicate)), vec![
        delete,
    ]);
    let rows = on_off(t).await;
    assert_eq!(rows.len(), ROWS - 256 - 2);
}
