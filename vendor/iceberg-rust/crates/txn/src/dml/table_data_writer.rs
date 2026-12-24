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
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema as ArrowSchema};
use repark_iceberg_format::metadata_columns::{
    format_supports_row_lineage, schema_with_row_lineage,
};
use repark_iceberg_format::spec::{
    DataFile, DataFileFormat, MetricsConfig, PartitionSpecRef, SchemaRef as IcebergSchemaRef,
    TableProperties,
};
use repark_iceberg_read::arrow::FieldMatchMode;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::arrow::{PROJECTED_PARTITION_VALUE_COLUMN, PartitionValueCalculator};
use repark_iceberg_write::dml::{DmlError, table_prefix_batch};
use repark_iceberg_write::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use repark_iceberg_write::writer::file_writer::AnyFileWriterBuilder;
use repark_iceberg_write::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, TableLocationGenerator,
};
use repark_iceberg_write::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use repark_iceberg_write::writer::task_writer::TaskWriter;

pub fn table_write_schema(table: &Table) -> Result<IcebergSchemaRef, DmlError> {
    let schema = table.metadata().current_schema().clone();
    if format_supports_row_lineage(table.metadata().format_version()) {
        Ok(Arc::new(
            schema_with_row_lineage(schema.as_ref()).map_err(DmlError::Iceberg)?,
        ))
    } else {
        Ok(schema)
    }
}

type DmlDataFileWriterBuilder =
    DataFileWriterBuilder<AnyFileWriterBuilder, TableLocationGenerator, DefaultFileNameGenerator>;

type DmlRollingBuilder = RollingFileWriterBuilder<
    AnyFileWriterBuilder,
    TableLocationGenerator,
    DefaultFileNameGenerator,
>;

pub struct TableDataWriter {
    writer: Option<TaskWriter<DmlDataFileWriterBuilder>>,
    schema: IcebergSchemaRef,
    table_field_count: usize,
    partition_spec: PartitionSpecRef,
    calculator: Option<PartitionValueCalculator>,
    rolling_builder: DmlRollingBuilder,
    run_target: usize,
    closed_files: Vec<DataFile>,
}

impl TableDataWriter {
    pub fn try_new(table: &Table, partition_spec: PartitionSpecRef) -> Result<Self, DmlError> {
        let table_schema = table.metadata().current_schema().clone();
        let table_field_count = table_schema.as_struct().fields().len();
        let schema = table_write_schema(table)?;

        let table_props = table
            .metadata()
            .table_properties()
            .map_err(DmlError::Iceberg)?;
        let file_format = DataFileFormat::from_str(&table_props.write_format_default)
            .map_err(DmlError::Iceberg)?;
        let file_writer_builder = AnyFileWriterBuilder::for_format(
            file_format,
            schema.clone(),
            table.metadata().properties(),
            MetricsConfig::for_table(table.metadata()).map_err(DmlError::Iceberg)?,
            FieldMatchMode::Name,
        )
        .map_err(DmlError::Iceberg)?;
        let location_gen =
            TableLocationGenerator::new(table.metadata()).map_err(DmlError::Iceberg)?;
        let file_name_gen =
            DefaultFileNameGenerator::new(uuid::Uuid::now_v7().to_string(), None, file_format);
        let run_target = table
            .metadata()
            .properties()
            .get(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES)
            .map(|value| {
                value.parse::<u64>().map_err(|error| {
                    DmlError::InvalidProperty(format!(
                        "Invalid value '{value}' for table property '{}': {error}",
                        TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES
                    ))
                })
            })
            .transpose()?
            .map(|target| usize::try_from(target).unwrap_or(usize::MAX))
            .unwrap_or(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);
        let rolling_builder = RollingFileWriterBuilder::new(
            file_writer_builder,
            run_target,
            table.file_io().clone(),
            location_gen,
            file_name_gen,
        );

        let calculator = if partition_spec.is_unpartitioned() {
            None
        } else {
            Some(
                PartitionValueCalculator::try_new(&partition_spec, &table_schema)
                    .map_err(DmlError::Iceberg)?,
            )
        };

        Ok(Self {
            writer: None,
            schema,
            table_field_count,
            partition_spec,
            calculator,
            rolling_builder,
            run_target,
            closed_files: Vec::new(),
        })
    }

    pub fn run_target(&self) -> usize {
        self.run_target
    }

    fn ensure_writer(
        &mut self,
        sort_order_id: Option<i32>,
    ) -> Result<&mut TaskWriter<DmlDataFileWriterBuilder>, DmlError> {
        if self.writer.is_none() {
            let mut builder = DataFileWriterBuilder::new(self.rolling_builder.clone())
                .with_partition_spec(self.partition_spec.as_ref().clone());
            if let Some(sort_order_id) = sort_order_id {
                builder = builder.with_sort_order_id(sort_order_id);
            }
            let writer = TaskWriter::try_new(
                builder,
                true,
                self.schema.clone(),
                self.partition_spec.clone(),
            )
            .map_err(DmlError::Iceberg)?;
            self.writer = Some(writer);
        }
        self.writer
            .as_mut()
            .ok_or_else(|| DmlError::Invariant("StreamingDataFileWriter not initialized".into()))
    }

    pub fn prepare_for_write(&self, batch: RecordBatch) -> Result<RecordBatch, DmlError> {
        if self.partition_spec.is_unpartitioned() {
            return Ok(batch);
        }
        let calculator = self.calculator.as_ref().ok_or_else(|| {
            DmlError::Invariant("StreamingDataFileWriter partition calculator missing".to_string())
        })?;
        let partition_source = table_prefix_batch(&batch, self.table_field_count)?;
        let partition_array = calculator
            .calculate(&partition_source)
            .map_err(DmlError::Iceberg)?;

        let partition_field = Field::new(
            PROJECTED_PARTITION_VALUE_COLUMN,
            partition_array.data_type().clone(),
            false,
        );
        let extended_schema = Arc::new(ArrowSchema::new(
            batch
                .schema()
                .fields()
                .iter()
                .cloned()
                .chain(std::iter::once(Arc::new(partition_field)))
                .collect::<Vec<_>>(),
        ));
        let mut extended_columns: Vec<ArrayRef> = batch.columns().to_vec();
        extended_columns.push(partition_array);
        RecordBatch::try_new(extended_schema, extended_columns)
            .map_err(|e| DmlError::Arrow(e, None))
    }

    pub async fn write_prepared(
        &mut self,
        batch: RecordBatch,
        sort_order_id: Option<i32>,
    ) -> Result<(), DmlError> {
        self.ensure_writer(sort_order_id)?
            .write(batch)
            .await
            .map_err(DmlError::Iceberg)
    }

    pub async fn close_run(&mut self) -> Result<(), DmlError> {
        if let Some(writer) = self.writer.take() {
            self.closed_files
                .extend(writer.close().await.map_err(DmlError::Iceberg)?);
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<Vec<DataFile>, DmlError> {
        let mut files = std::mem::take(&mut self.closed_files);
        if let Some(writer) = self.writer.take() {
            files.extend(writer.close().await.map_err(DmlError::Iceberg)?);
        }
        Ok(files)
    }
}
