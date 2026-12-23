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

use repark_avro::container::ContainerWriter;
use repark_avro::encode::{put_bytes, put_items, put_long, put_optional};
use repark_iceberg_error::{Error, ErrorKind, Result};
use serde_json::to_vec;

use super::partition::{PartitionWriter, repeated_id};
use super::{invalid, schema_text};
use crate::spec::{
    DataFile, DataFileFormat, Datum, FormatVersion, ManifestEntry, ManifestMetadata, StructType,
};

struct FileEncoder<'a> {
    version: FormatVersion,
    partition: PartitionWriter<'a>,
}

impl<'a> FileEncoder<'a> {
    fn new(partition_type: &'a StructType, version: FormatVersion) -> Self {
        Self {
            version,
            partition: PartitionWriter::new(partition_type),
        }
    }

    fn schema_text(&self, text: impl Fn(FormatVersion, &str) -> String) -> Result<String> {
        let reserved = text(self.version, "");
        let used = |id: &i32| schema_text::uses_id(&reserved, *id);
        if let Some(id) = self
            .partition
            .field_ids()
            .find(used)
            .or_else(|| repeated_id(self.partition.field_ids()))
        {
            return Err(invalid(format!(
                "The partition field id {id} is used twice in the manifest schema"
            )));
        }
        Ok(text(self.version, &self.partition.schema_text()?))
    }

    fn put(&self, out: &mut Vec<u8>, file: &DataFile) -> Result<()> {
        let v1 = self.version == FormatVersion::V1;
        if !v1 {
            put_long(out, file.content as i64);
        }
        put_bytes(out, file.file_path.as_bytes());
        put_bytes(out, format_name(file.file_format).as_bytes());
        self.partition.put(out, &file.partition)?;
        put_long(out, file.record_count.try_into()?);
        put_long(out, file.file_size_in_bytes.try_into()?);
        if v1 {
            put_long(out, 0);
        }
        put_counts(out, &file.column_sizes)?;
        put_counts(out, &file.value_counts)?;
        put_counts(out, &file.null_value_counts)?;
        put_counts(out, &file.nan_value_counts)?;
        put_bounds(out, &file.lower_bounds)?;
        put_bounds(out, &file.upper_bounds)?;
        put_optional(out, file.key_metadata.as_deref(), put_bytes);
        put_integers(out, file.split_offsets.as_deref())?;
        if !v1 {
            put_integers(out, file.equality_ids.as_deref())?;
        }
        put_optional(out, file.sort_order_id.map(i64::from), put_long);
        if !v1 {
            put_optional(out, file.first_row_id, put_long);
            let referenced = file.referenced_data_file.as_deref().map(str::as_bytes);
            put_optional(out, referenced, put_bytes);
            put_optional(out, file.content_offset, put_long);
            put_optional(out, file.content_size_in_bytes, put_long);
        }
        Ok(())
    }
}

fn format_name(format: DataFileFormat) -> &'static str {
    match format {
        DataFileFormat::Avro => "AVRO",
        DataFileFormat::Orc => "ORC",
        DataFileFormat::Parquet => "PARQUET",
        DataFileFormat::Puffin => "PUFFIN",
    }
}

#[cfg(not(any(test, feature = "test-support")))]
fn in_written_order(counts: &HashMap<i32, u64>) -> impl ExactSizeIterator<Item = (&i32, &u64)> {
    counts.iter()
}

#[cfg(any(test, feature = "test-support"))]
fn in_written_order(counts: &HashMap<i32, u64>) -> impl ExactSizeIterator<Item = (&i32, &u64)> {
    let mut counts: Vec<(&i32, &u64)> = counts.iter().collect();
    counts.sort_unstable();
    counts.into_iter()
}

fn put_counts(out: &mut Vec<u8>, counts: &HashMap<i32, u64>) -> Result<()> {
    put_long(out, 1);
    put_items(out, in_written_order(counts), |out, (id, count)| {
        put_long(out, i64::from(*id));
        put_long(out, (*count).try_into()?);
        Ok(())
    })
}

fn put_bounds(out: &mut Vec<u8>, bounds: &HashMap<i32, Datum>) -> Result<()> {
    put_long(out, 1);
    put_items(out, bounds.iter(), |out, (id, bound)| {
        put_long(out, i64::from(*id));
        put_bytes(out, &bound.to_bytes()?);
        Ok(())
    })
}

fn put_integers<T: Copy + Into<i64>>(out: &mut Vec<u8>, values: Option<&[T]>) -> Result<()> {
    let Some(values) = values else {
        put_long(out, 0);
        return Ok(());
    };
    put_long(out, 1);
    put_items(out, values.iter(), |out, value| {
        put_long(out, (*value).into());
        Ok(())
    })
}

pub(in crate::spec::manifest) struct ManifestEncoder<'a> {
    files: FileEncoder<'a>,
    writer: ContainerWriter,
}

impl<'a> ManifestEncoder<'a> {
    pub(in crate::spec::manifest) fn new(
        metadata: &ManifestMetadata,
        partition_type: &'a StructType,
    ) -> Result<Self> {
        let files = FileEncoder::new(partition_type, metadata.format_version);
        let schema = files.schema_text(schema_text::manifest_entry)?;
        let table_schema = to_vec(&metadata.schema).map_err(|err| {
            Error::new(ErrorKind::DataInvalid, "Fail to serialize table schema").with_source(err)
        })?;
        let spec = &metadata.partition_spec;
        let partition_spec = to_vec(spec.fields()).map_err(|err| {
            Error::new(ErrorKind::DataInvalid, "Fail to serialize partition spec").with_source(err)
        })?;
        let schema_id = metadata.schema.schema_id().to_string();
        let spec_id = spec.spec_id().to_string();
        let version = (metadata.format_version as u8).to_string();
        let content = metadata.content.to_string();
        let values: [(&str, &[u8]); 6] = [
            ("schema", &table_schema),
            ("schema-id", schema_id.as_bytes()),
            ("partition-spec", &partition_spec),
            ("partition-spec-id", spec_id.as_bytes()),
            ("format-version", version.as_bytes()),
            ("content", content.as_bytes()),
        ];
        let values = match metadata.format_version {
            FormatVersion::V1 => &values[..5],
            FormatVersion::V2 | FormatVersion::V3 => &values,
        };
        Ok(Self {
            files,
            writer: ContainerWriter::new(&schema, values),
        })
    }

    pub(in crate::spec::manifest) fn append(&mut self, entry: &ManifestEntry) -> Result<()> {
        let files = &self.files;
        self.writer.append(|out| {
            put_long(out, entry.status as i64);
            if files.version == FormatVersion::V1 {
                put_long(out, entry.snapshot_id.unwrap_or_default());
            } else {
                put_optional(out, entry.snapshot_id, put_long);
                put_optional(out, entry.sequence_number, put_long);
                put_optional(out, entry.file_sequence_number, put_long);
            }
            files.put(out, &entry.data_file)
        })
    }

    pub(in crate::spec::manifest) fn finish(self) -> Vec<u8> {
        self.writer.finish()
    }
}

pub(in crate::spec::manifest) fn encode_data_files(
    files: impl IntoIterator<Item = DataFile>,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<Vec<u8>> {
    let encoder = FileEncoder::new(partition_type, version);
    let schema = encoder.schema_text(|version, partition_fields| {
        schema_text::data_file("data_file", version, partition_fields)
    })?;
    let mut writer = ContainerWriter::new(&schema, &[]);
    for file in files {
        writer.append(|out| encoder.put(out, &file))?;
    }
    Ok(writer.finish())
}
