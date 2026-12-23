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

mod data_file;
mod entry;
mod partition;
mod schema_text;
mod stats;
mod write;

use std::io::Read;
use std::sync::Arc;

use repark_avro::container::{Container, ContainerStream, Header};
use repark_avro::schema::WriterSchema;
use repark_avro::source::Fit;
use repark_iceberg_error::{Error, ErrorKind, Result};

use self::data_file::DataFilePlan;
use self::entry::EntryPlan;
pub(super) use self::write::{ManifestEncoder, encode_data_files};
use super::{DataFile, ManifestEntry, ManifestMetadata};
use crate::spec::plan_cache::PlanCache;
use crate::spec::{FormatVersion, Schema, SchemaRef, StructType};

const PLANNED_KEYS: [&str; 7] = [
    "avro.schema",
    "schema",
    "schema-id",
    "partition-spec",
    "partition-spec-id",
    "format-version",
    "content",
];

static PLANS: PlanCache<ManifestPlan> = PlanCache::new();

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

fn required<T>(value: Option<T>, name: &str) -> Result<T> {
    value.ok_or_else(|| invalid(format!("The manifest has a null in place of {name}")))
}

struct ManifestPlan {
    schema: WriterSchema,
    metadata: ManifestMetadata,
    entry: Fit<EntryPlan>,
}

impl ManifestPlan {
    fn build(schema: &[u8], metadata: ManifestMetadata) -> Result<Self> {
        let schema = WriterSchema::parse(schema)?;
        let partition_type = metadata.partition_spec.partition_type(&metadata.schema)?;
        let entry = EntryPlan::fit(&schema, &partition_type, metadata.format_version);
        Ok(Self {
            schema,
            metadata,
            entry,
        })
    }
}

fn build_plan(
    header: &Header<'_>,
    schema_fallback: Option<SchemaRef>,
) -> Result<(ManifestPlan, bool)> {
    let (metadata, used_fallback) =
        ManifestMetadata::parse_values(&|key| header.get(key), schema_fallback)?;
    Ok((
        ManifestPlan::build(header.schema()?, metadata)?,
        used_fallback,
    ))
}

fn plan_of(header: &Header<'_>, schema_fallback: Option<SchemaRef>) -> Result<Arc<ManifestPlan>> {
    let texts = PLANNED_KEYS.map(|key| header.get(key));
    if let Some(plan) = PLANS.get(&texts) {
        return Ok(plan);
    }
    let (plan, used_fallback) = build_plan(header, schema_fallback)?;
    let plan = Arc::new(plan);
    if !used_fallback {
        PLANS.keep(&texts, &plan);
    }
    Ok(plan)
}

pub(super) fn read_manifest(
    bytes: &[u8],
    schema_fallback: Option<SchemaRef>,
) -> Result<(ManifestMetadata, Vec<ManifestEntry>)> {
    let file = Container::open(bytes)?;
    let plan = plan_of(file.header(), schema_fallback)?;
    let entries = file.read_entries(|decoder| {
        let entry = plan
            .entry
            .as_ref()
            .map_err(|reason| invalid(reason.as_str()))?;
        entry.read(&plan.schema, &plan.metadata, decoder)
    })?;
    Ok((plan.metadata.clone(), entries))
}

#[cfg(test)]
pub(super) fn plan_manifest(bytes: &[u8]) -> Result<impl Sized> {
    build_plan(Container::open(bytes)?.header(), None)
}

pub(super) fn read_data_files(
    reader: impl Read,
    schema: &Schema,
    partition_spec_id: i32,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<Vec<DataFile>> {
    let file = ContainerStream::open(reader)?;
    let written = WriterSchema::parse(file.header()?.schema()?)?;
    let plan = DataFilePlan::fit(
        &written,
        written.node(written.root()),
        partition_type,
        version,
    );
    file.read_entries(|decoder| {
        let plan = plan.as_ref().map_err(|reason| invalid(reason.as_str()))?;
        plan.read(&written, schema, partition_spec_id, decoder)
    })
}
