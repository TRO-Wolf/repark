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

use std::str::FromStr;

use arrow_array::RecordBatch;
use repark_iceberg_error::Result;
use repark_iceberg_format::spec::{
    DataFileFormat, FormatVersion, MetricsConfig, PartitionSpecRef, StructType,
    serialize_data_file_to_json,
};
use repark_iceberg_read::arrow::FieldMatchMode;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use repark_iceberg_write::writer::file_writer::AnyFileWriterBuilder;
use repark_iceberg_write::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, TableLocationGenerator,
};
use repark_iceberg_write::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use repark_iceberg_write::writer::task_writer::TaskWriter;
use uuid::Uuid;

type TableFileTaskWriter = TaskWriter<
    DataFileWriterBuilder<AnyFileWriterBuilder, TableLocationGenerator, DefaultFileNameGenerator>,
>;

pub struct TableFileWriter {
    task_writer: TableFileTaskWriter,
    partition_type: StructType,
    format_version: FormatVersion,
}

impl TableFileWriter {
    pub fn try_new(
        table: &Table,
        partition_spec: PartitionSpecRef,
        sort_order_id: Option<i32>,
    ) -> Result<Self> {
        let format_version = table.metadata().format_version();

        // Get typed table properties
        let table_props = table.metadata().table_properties()?;

        // Check data file format
        let file_format = DataFileFormat::from_str(&table_props.write_format_default)?;
        let file_writer_builder = AnyFileWriterBuilder::for_format(
            file_format,
            table.metadata().current_schema().clone(),
            table.metadata().properties(),
            MetricsConfig::for_table(table.metadata())?,
            FieldMatchMode::Name,
        )?;
        let target_file_size = table_props.write_target_file_size_bytes;

        let file_io = table.file_io().clone();
        // todo location_gen and file_name_gen should be configurable
        let location_generator = TableLocationGenerator::new(table.metadata())?;
        // todo filename prefix/suffix should be configurable
        let file_name_generator =
            DefaultFileNameGenerator::new(Uuid::now_v7().to_string(), None, file_format);
        let rolling_writer_builder = RollingFileWriterBuilder::new(
            file_writer_builder,
            target_file_size,
            file_io,
            location_generator,
            file_name_generator,
        );
        let fanout_enabled = table_props.write_datafusion_fanout_enabled;
        let schema = table.metadata().current_schema().clone();
        let partition_type = partition_spec.partition_type(&schema)?;
        let mut data_file_writer_builder = DataFileWriterBuilder::new(rolling_writer_builder)
            .with_partition_spec(partition_spec.as_ref().clone());
        if let Some(sort_order_id) = sort_order_id {
            data_file_writer_builder = data_file_writer_builder.with_sort_order_id(sort_order_id);
        }
        let task_writer = TaskWriter::try_new(
            data_file_writer_builder,
            fanout_enabled,
            schema.clone(),
            partition_spec,
        )?;
        Ok(Self {
            task_writer,
            partition_type,
            format_version,
        })
    }

    pub async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.task_writer.write(batch).await
    }

    pub async fn close(self) -> Result<Vec<String>> {
        let data_files = self.task_writer.close().await?;

        // Convert builders to data files and then to JSON strings
        data_files
            .into_iter()
            .map(|data_file| {
                serialize_data_file_to_json(data_file, &self.partition_type, self.format_version)
            })
            .collect::<Result<Vec<String>>>()
    }
}
