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

//! This module contains the writer for data file format supported by iceberg: parquet, orc.

use arrow_array::RecordBatch;
use futures::Future;
use repark_iceberg_error::Result;
use repark_iceberg_format::spec::{DataFileBuilder, SchemaRef};

use super::CurrentFileStatus;

mod any_writer;
pub use any_writer::{AnyFileWriter, AnyFileWriterBuilder};
mod avro_reject;
mod avro_writer;
mod decimal_precision;
pub use avro_writer::{AvroWriter, AvroWriterBuilder};
mod orc_writer;
pub use orc_writer::{OrcWriter, OrcWriterBuilder};
mod parquet_unknown;
mod parquet_writer;
pub use parquet_writer::{ParquetWriter, ParquetWriterBuilder};
mod parquet_compression;
mod parquet_footer;
pub use parquet_compression::parquet_compression_from_properties;
pub(crate) use parquet_footer::DELETE_TYPE_META_KEY;
pub use parquet_footer::{
    equality_delete_writer_properties, equality_delete_writer_properties_for,
};

#[cfg(test)]
mod parquet_footer_tests;

use repark_iceberg_io::OutputFile;

pub mod location_generator;
/// Module providing writers that can automatically roll over to new files based on size thresholds.
pub mod rolling_writer;

type DefaultOutput = Vec<DataFileBuilder>;

/// File writer builder trait.
pub trait FileWriterBuilder<O = DefaultOutput>: Clone + Send + Sync + 'static {
    /// The associated file writer type.
    type R: FileWriter<O>;
    /// Build file writer.
    fn build(&self, output_file: OutputFile) -> impl Future<Output = Result<Self::R>> + Send;
    /// Iceberg schema this builder writes. Used to fill `write-default` for missing columns.
    fn iceberg_schema(&self) -> Option<&SchemaRef> {
        None
    }
}

/// File writer focus on writing record batch to different physical file format.(Such as parquet. orc)
pub trait FileWriter<O = DefaultOutput>: Send + CurrentFileStatus + 'static {
    /// Write record batch to file.
    fn write(&mut self, batch: &RecordBatch) -> impl Future<Output = Result<()>> + Send;
    /// Close file writer.
    fn close(self) -> impl Future<Output = Result<O>> + Send;
}
