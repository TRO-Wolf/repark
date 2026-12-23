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

use apache_avro::types::Value;
use apache_avro::{Codec, Reader, Schema as AvroSchema, Writer, from_value};
use repark_iceberg_error::Result;

use super::_const_schema::{
    MANIFEST_LIST_AVRO_SCHEMA_V1, MANIFEST_LIST_AVRO_SCHEMA_V2, MANIFEST_LIST_AVRO_SCHEMA_V3,
};
use super::_serde::{
    ManifestFileV1, ManifestFileV2, ManifestFileV3, ManifestListV1, ManifestListV2, ManifestListV3,
};
use super::{ManifestFile, ManifestList};
use crate::spec::FormatVersion;

pub(super) fn schema(version: FormatVersion) -> &'static AvroSchema {
    match version {
        FormatVersion::V1 => &MANIFEST_LIST_AVRO_SCHEMA_V1,
        FormatVersion::V2 => &MANIFEST_LIST_AVRO_SCHEMA_V2,
        FormatVersion::V3 => &MANIFEST_LIST_AVRO_SCHEMA_V3,
    }
}

pub(crate) fn read_list(bs: &[u8], version: FormatVersion) -> Result<ManifestList> {
    match version {
        FormatVersion::V1 => {
            let reader = Reader::with_schema(schema(version), bs)?;
            let values = Value::Array(reader.collect::<std::result::Result<Vec<Value>, _>>()?);
            from_value::<ManifestListV1>(&values)?.try_into()
        }
        FormatVersion::V2 => {
            let reader = Reader::new(bs)?;
            let values = Value::Array(reader.collect::<std::result::Result<Vec<Value>, _>>()?);
            from_value::<ManifestListV2>(&values)?.try_into()
        }
        FormatVersion::V3 => {
            let reader = Reader::new(bs)?;
            let values = Value::Array(reader.collect::<std::result::Result<Vec<Value>, _>>()?);
            from_value::<ManifestListV3>(&values)?.try_into()
        }
    }
}

pub(crate) fn write_list(
    metadata: impl IntoIterator<Item = (String, String)>,
    manifests: impl IntoIterator<Item = ManifestFile>,
    version: FormatVersion,
    codec: Codec,
) -> Result<Vec<u8>> {
    let mut writer = Writer::with_codec(schema(version), Vec::new(), codec);
    for (key, value) in metadata {
        writer.add_user_metadata(key, value)?;
    }
    for manifest in manifests {
        match version {
            FormatVersion::V1 => writer.append_ser(ManifestFileV1::try_from(manifest)?)?,
            FormatVersion::V2 => writer.append_ser(ManifestFileV2::try_from(manifest)?)?,
            FormatVersion::V3 => writer.append_ser(ManifestFileV3::try_from(manifest)?)?,
        };
    }
    Ok(writer.into_inner()?)
}
