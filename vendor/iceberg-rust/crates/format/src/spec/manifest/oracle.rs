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

use std::io::Read;

use apache_avro::types::Value;
use apache_avro::{
    Codec, Reader as AvroReader, Schema as AvroSchema, Writer as AvroWriter, from_value, to_value,
};
use repark_iceberg_error::Result;

use super::_serde::{DataFileSerde, ManifestEntryV1, ManifestEntryV2};
use super::entry_schema::{
    data_file_schema_v1, data_file_schema_v2, data_file_schema_v3, manifest_schema_v1,
    manifest_schema_v2,
};
use super::{DataFile, ManifestEntry, ManifestMetadata};
use crate::avro::names::{sanitize_avro_value_names, strictify_avro_field_names};
use crate::spec::{FormatVersion, Schema, SchemaRef, StructType};

pub(super) fn manifest_schema(
    partition_type: &StructType,
    version: FormatVersion,
    for_read: bool,
) -> Result<AvroSchema> {
    let mut schema = match version {
        FormatVersion::V1 => manifest_schema_v1(partition_type, for_read)?,
        FormatVersion::V2 | FormatVersion::V3 => manifest_schema_v2(partition_type, for_read)?,
    };
    if for_read {
        strictify_avro_field_names(&mut schema);
    }
    Ok(schema)
}

pub(super) fn data_file_schema(
    partition_type: &StructType,
    version: FormatVersion,
    for_read: bool,
) -> Result<AvroSchema> {
    let mut schema = match version {
        FormatVersion::V1 => data_file_schema_v1(partition_type, for_read)?,
        FormatVersion::V2 => data_file_schema_v2(partition_type, for_read)?,
        FormatVersion::V3 => data_file_schema_v3(partition_type, for_read)?,
    };
    if for_read {
        strictify_avro_field_names(&mut schema);
    }
    Ok(schema)
}

pub(super) fn entry_from_value(
    value: &Value,
    metadata: &ManifestMetadata,
    partition_type: &StructType,
) -> Result<ManifestEntry> {
    let spec_id = metadata.partition_spec.spec_id();
    match metadata.format_version {
        FormatVersion::V1 => from_value::<ManifestEntryV1>(value)?.try_into(
            spec_id,
            partition_type,
            &metadata.schema,
        ),
        FormatVersion::V2 | FormatVersion::V3 => from_value::<ManifestEntryV2>(value)?.try_into(
            spec_id,
            partition_type,
            &metadata.schema,
        ),
    }
}

pub(crate) fn read_manifest(
    bs: &[u8],
    schema_fallback: Option<SchemaRef>,
) -> Result<(ManifestMetadata, Vec<ManifestEntry>)> {
    let (head, body) = repark_avro::ocf::repaired_ocf_parts(bs)?;
    let reader = AvroReader::new(head.as_ref().chain(body))?;
    let metadata =
        ManifestMetadata::parse_with_schema_fallback(reader.user_metadata(), schema_fallback)?;
    let partition_type = metadata.partition_spec.partition_type(&metadata.schema)?;
    let schema = manifest_schema(&partition_type, metadata.format_version, true)?;
    let entries = AvroReader::with_schema(&schema, head.as_ref().chain(body))?
        .map(|value| entry_from_value(&value?, &metadata, &partition_type))
        .collect::<Result<Vec<_>>>()?;
    Ok((metadata, entries))
}

pub(crate) fn write_manifest(
    metadata: &ManifestMetadata,
    entries: impl IntoIterator<Item = ManifestEntry>,
    codec: Codec,
) -> Result<Vec<u8>> {
    let partition_type = metadata.partition_spec.partition_type(&metadata.schema)?;
    let schema = manifest_schema(&partition_type, metadata.format_version, false)?;
    let mut writer = AvroWriter::with_codec(&schema, Vec::new(), codec);
    let spec = &metadata.partition_spec;
    let mut user_metadata = vec![
        ("schema", serde_json::to_vec(&metadata.schema)?),
        ("schema-id", metadata.schema.schema_id().to_string().into()),
        ("partition-spec", serde_json::to_vec(spec.fields())?),
        ("partition-spec-id", spec.spec_id().to_string().into()),
        (
            "format-version",
            (metadata.format_version as u8).to_string().into(),
        ),
    ];
    if metadata.format_version != FormatVersion::V1 {
        user_metadata.push(("content", metadata.content.to_string().into()));
    }
    for (key, value) in user_metadata {
        writer.add_user_metadata(key.to_string(), value)?;
    }
    for entry in entries {
        let value = match metadata.format_version {
            FormatVersion::V1 => to_value(ManifestEntryV1::try_from(entry, &partition_type)?)?,
            FormatVersion::V2 | FormatVersion::V3 => {
                to_value(ManifestEntryV2::try_from(entry, &partition_type)?)?
            }
        };
        writer.append(sanitize_avro_value_names(value).resolve(&schema)?)?;
    }
    Ok(writer.into_inner()?)
}

pub(crate) fn write_data_files(
    data_files: impl IntoIterator<Item = DataFile>,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<Vec<u8>> {
    let schema = data_file_schema(partition_type, version, false)?;
    let mut writer = AvroWriter::new(&schema, Vec::new());
    for data_file in data_files {
        let value = to_value(DataFileSerde::try_from(
            data_file,
            partition_type,
            FormatVersion::V1,
        )?)?;
        writer.append(sanitize_avro_value_names(value).resolve(&schema)?)?;
    }
    Ok(writer.into_inner()?)
}

pub(crate) fn read_data_files<R: Read>(
    reader: &mut R,
    schema: &Schema,
    partition_spec_id: i32,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<Vec<DataFile>> {
    let avro_schema = data_file_schema(partition_type, version, true)?;
    let stream = repark_avro::ocf::ocf_repaired_stream(reader)?;
    AvroReader::with_schema(&avro_schema, stream)?
        .map(|value| {
            from_value::<DataFileSerde>(&value?)?.try_into(
                partition_spec_id,
                partition_type,
                schema,
            )
        })
        .collect()
}
