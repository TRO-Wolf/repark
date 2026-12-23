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

use repark_avro::container::Container;
use repark_avro::decode::Decoder;
use repark_avro::encode::{put_bytes, put_long, put_optional};
use repark_avro::schema::{Node, NodeId, WriterSchema};
use repark_avro::source::{
    Binary, Fit, Flag, Integer, List, Slot, Wanted, fit_record, match_fields,
};
use repark_iceberg_error::{Error, ErrorKind, Result};
use serde_bytes::ByteBuf;

use super::{FieldSummary, ManifestContentType, ManifestFile, ManifestList};
use crate::spec::FormatVersion;
use crate::spec::avro_text::{optional, required};
use crate::spec::plan_cache::PlanCache;

const SUMMARY: &str = concat!(
    r#"{"type":"record","name":"r508","fields":["#,
    required!("contains_null", "boolean", 509),
    ",",
    optional!("contains_nan", "boolean", 518),
    ",",
    optional!("lower_bound", "bytes", 510),
    ",",
    optional!("upper_bound", "bytes", 511),
    "]}"
);

const HEAD: &str = concat!(
    r#"{"type":"record","name":"manifest_file","fields":["#,
    required!("manifest_path", "string", 500),
    ",",
    required!("manifest_length", "long", 501),
    ",",
    required!("partition_spec_id", "int", 502),
    ","
);

const COUNTS_V1: &str = concat!(
    required!("added_snapshot_id", "long", 503),
    ",",
    optional!("added_data_files_count", "int", 504),
    ",",
    optional!("existing_data_files_count", "int", 505),
    ",",
    optional!("deleted_data_files_count", "int", 506),
    ",",
    optional!("added_rows_count", "long", 512),
    ",",
    optional!("existing_rows_count", "long", 513),
    ",",
    optional!("deleted_rows_count", "long", 514),
    ","
);

const COUNTS_V2: &str = concat!(
    required!("content", "int", 517),
    ",",
    required!("sequence_number", "long", 515),
    ",",
    required!("min_sequence_number", "long", 516),
    ",",
    required!("added_snapshot_id", "long", 503),
    ",",
    required!("added_files_count", "int", 504),
    ",",
    required!("existing_files_count", "int", 505),
    ",",
    required!("deleted_files_count", "int", 506),
    ",",
    required!("added_rows_count", "long", 512),
    ",",
    required!("existing_rows_count", "long", 513),
    ",",
    required!("deleted_rows_count", "long", 514),
    ","
);

const KEY_METADATA: &str = optional!("key_metadata", "bytes", 519);
const FIRST_ROW_ID: &str = concat!(",", optional!("first_row_id", "long", 520));

const LARGEST_ITEM_BLOCK: usize = 1_025;

static PLANS_V1: PlanCache<ListPlan> = PlanCache::new();
static PLANS_V2: PlanCache<ListPlan> = PlanCache::new();
static PLANS_V3: PlanCache<ListPlan> = PlanCache::new();

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

fn required<T>(value: Option<T>, name: &str) -> Result<T> {
    value.ok_or_else(|| invalid(format!("The manifest list has a null in place of {name}")))
}

pub(super) fn schema_text(version: FormatVersion) -> String {
    let (counts, tail) = match version {
        FormatVersion::V1 => (COUNTS_V1, ""),
        FormatVersion::V2 => (COUNTS_V2, ""),
        FormatVersion::V3 => (COUNTS_V2, FIRST_ROW_ID),
    };
    format!(
        r#"{HEAD}{counts}{{"name":"partitions","type":["null",{{"type":"array","items":{SUMMARY},"element-id":508}}],"default":null,"field-id":507}},{KEY_METADATA}{tail}]}}"#
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Field {
    Path,
    Length,
    SpecId,
    Content,
    SequenceNumber,
    MinSequenceNumber,
    SnapshotId,
    AddedFiles,
    ExistingFiles,
    DeletedFiles,
    AddedRows,
    ExistingRows,
    DeletedRows,
    Partitions,
    KeyMetadata,
    FirstRowId,
}

const FIELDS: [(Field, &[&str], i32); 16] = [
    (Field::Path, &["manifest_path"], 500),
    (Field::Length, &["manifest_length"], 501),
    (Field::SpecId, &["partition_spec_id"], 502),
    (Field::Content, &["content"], 517),
    (Field::SequenceNumber, &["sequence_number"], 515),
    (Field::MinSequenceNumber, &["min_sequence_number"], 516),
    (Field::SnapshotId, &["added_snapshot_id"], 503),
    (
        Field::AddedFiles,
        &["added_files_count", "added_data_files_count"],
        504,
    ),
    (
        Field::ExistingFiles,
        &["existing_files_count", "existing_data_files_count"],
        505,
    ),
    (
        Field::DeletedFiles,
        &["deleted_files_count", "deleted_data_files_count"],
        506,
    ),
    (Field::AddedRows, &["added_rows_count"], 512),
    (Field::ExistingRows, &["existing_rows_count"], 513),
    (Field::DeletedRows, &["deleted_rows_count"], 514),
    (Field::Partitions, &["partitions"], 507),
    (Field::KeyMetadata, &["key_metadata"], 519),
    (Field::FirstRowId, &["first_row_id"], 520),
];

impl Field {
    fn is_read(self, version: FormatVersion) -> bool {
        match self {
            Self::Content | Self::SequenceNumber | Self::MinSequenceNumber => {
                version != FormatVersion::V1
            }
            Self::FirstRowId => version == FormatVersion::V3,
            _ => true,
        }
    }

    fn is_required(self, version: FormatVersion) -> bool {
        match self {
            Self::Path | Self::Length | Self::SpecId | Self::SnapshotId => true,
            Self::AddedFiles
            | Self::ExistingFiles
            | Self::DeletedFiles
            | Self::AddedRows
            | Self::ExistingRows
            | Self::DeletedRows => version != FormatVersion::V1,
            _ => false,
        }
    }

    fn is_file_count(self) -> bool {
        matches!(
            self,
            Self::AddedFiles | Self::ExistingFiles | Self::DeletedFiles
        )
    }
}

#[derive(Clone, Debug)]
enum SummaryStep {
    Skip(NodeId),
    ContainsNull(Slot<Flag>),
    ContainsNan(Slot<Flag>),
    LowerBound(Slot<Binary>),
    UpperBound(Slot<Binary>),
}

#[derive(Clone, Debug)]
struct SummaryPlan {
    steps: Vec<SummaryStep>,
}

impl SummaryPlan {
    fn fit(schema: &WriterSchema, node: &Node) -> Fit<Self> {
        let written = fit_record(node)?;
        let fields: [(&[&str], i32); 4] = [
            (&["contains_null"], 509),
            (&["contains_nan"], 518),
            (&["lower_bound"], 510),
            (&["upper_bound"], 511),
        ];
        let matched = match_fields(
            written,
            &fields.map(|(names, id)| Wanted {
                names,
                field_id: Some(id),
            }),
        );
        if !matched.contains(&Some(0)) {
            return Err("A partition summary has no field 'contains_null' (509)".to_string());
        }
        let steps = written
            .iter()
            .zip(matched)
            .map(|(field, position)| {
                let flag = || Slot::build(schema, field.node, Flag::fit);
                let bound = || Slot::build(schema, field.node, Binary::fit);
                match position {
                    Some(0) => SummaryStep::ContainsNull(flag()),
                    Some(1) => SummaryStep::ContainsNan(flag()),
                    Some(2) => SummaryStep::LowerBound(bound()),
                    Some(3) => SummaryStep::UpperBound(bound()),
                    _ => SummaryStep::Skip(field.node),
                }
            })
            .collect();
        Ok(Self { steps })
    }

    fn read(&self, schema: &WriterSchema, decoder: &mut Decoder<'_>) -> Result<FieldSummary> {
        let mut contains_null = None;
        let mut summary = FieldSummary::default();
        for step in &self.steps {
            match step {
                SummaryStep::Skip(node) => schema.skip(*node, decoder)?,
                SummaryStep::ContainsNull(slot) => {
                    contains_null = slot.read(decoder, Flag::read)?;
                }
                SummaryStep::ContainsNan(slot) => {
                    summary.contains_nan = slot.read(decoder, Flag::read)?;
                }
                SummaryStep::LowerBound(slot) => {
                    summary.lower_bound = slot.read(decoder, Binary::read)?.map(ByteBuf::from);
                }
                SummaryStep::UpperBound(slot) => {
                    summary.upper_bound = slot.read(decoder, Binary::read)?.map(ByteBuf::from);
                }
            }
        }
        summary.contains_null = required(contains_null, "contains_null")?;
        Ok(summary)
    }
}

#[derive(Clone, Debug)]
enum Step {
    Skip(NodeId),
    Integer(Field, Slot<Integer>),
    Path(Slot<Binary>),
    KeyMetadata(Slot<Binary>),
    Partitions(Slot<List<SummaryPlan>>),
}

impl Field {
    fn name(self) -> &'static str {
        FIELDS
            .iter()
            .find(|(field, ..)| *field == self)
            .and_then(|(_, names, _)| names.first())
            .copied()
            .unwrap_or_default()
    }
}

struct EntryPlan {
    version: FormatVersion,
    steps: Vec<Step>,
}

impl EntryPlan {
    fn fit(schema: &WriterSchema, version: FormatVersion) -> Fit<Self> {
        let written = fit_record(schema.node(schema.root()))?;
        let v1 = version == FormatVersion::V1;
        let known: Vec<(Field, Wanted<'_>)> = FIELDS
            .iter()
            .filter(|(field, ..)| field.is_read(version))
            .map(|(field, names, id)| {
                let old_name_only = v1 && field.is_file_count();
                let wanted = Wanted {
                    names: if old_name_only { &names[1..] } else { names },
                    field_id: (!old_name_only).then_some(*id),
                };
                (*field, wanted)
            })
            .collect();
        let wanted: Vec<Wanted<'_>> = known.iter().map(|(_, wanted)| *wanted).collect();
        let matched = match_fields(written, &wanted);
        for (position, (field, wanted)) in known.iter().enumerate() {
            if field.is_required(version) && !matched.contains(&Some(position)) {
                return Err(format!(
                    "The manifest list has no field '{}' ({})",
                    field.name(),
                    wanted.field_id.unwrap_or_default()
                ));
            }
        }
        let steps = written
            .iter()
            .zip(matched)
            .map(
                |(field, position)| match position.and_then(|position| known.get(position)) {
                    None => Step::Skip(field.node),
                    Some((Field::Path, _)) => {
                        Step::Path(Slot::build(schema, field.node, Binary::fit_text))
                    }
                    Some((Field::KeyMetadata, _)) => {
                        Step::KeyMetadata(Slot::build(schema, field.node, Binary::fit))
                    }
                    Some((Field::Partitions, _)) => {
                        Step::Partitions(Slot::build(schema, field.node, |node| {
                            List::fit(schema, node, |node| SummaryPlan::fit(schema, node))
                        }))
                    }
                    Some((known, _)) => {
                        Step::Integer(*known, Slot::build(schema, field.node, Integer::fit))
                    }
                },
            )
            .collect();
        Ok(Self { version, steps })
    }

    fn read(&self, schema: &WriterSchema, decoder: &mut Decoder<'_>) -> Result<ManifestFile> {
        let mut path = None;
        let mut file = ManifestFile {
            manifest_path: String::new(),
            manifest_length: 0,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: 0,
            added_files_count: None,
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        };
        for step in &self.steps {
            match step {
                Step::Skip(node) => schema.skip(*node, decoder)?,
                Step::Path(slot) => path = slot.read(decoder, Binary::read_text)?,
                Step::KeyMetadata(slot) => {
                    file.key_metadata = slot.read(decoder, Binary::read)?.map(<[u8]>::to_vec);
                }
                Step::Partitions(slot) => {
                    file.partitions = slot.read(decoder, |list, decoder| {
                        list.read(decoder, Vec::with_capacity, |all, plan, decoder| {
                            all.push(plan.read(schema, decoder)?);
                            Ok(())
                        })
                    })?;
                }
                Step::Integer(field, slot) => {
                    let value = slot.read(decoder, Integer::read)?;
                    self.set(&mut file, *field, value)?;
                }
            }
        }
        file.manifest_path = required(path, "manifest_path")?.to_string();
        Ok(file)
    }

    fn set(&self, file: &mut ManifestFile, field: Field, value: Option<i64>) -> Result<()> {
        let Some(value) = value else {
            let may_be_null = field == Field::FirstRowId
                || (self.version == FormatVersion::V1 && !field.is_required(self.version));
            return if may_be_null {
                Ok(())
            } else {
                Err(invalid(format!(
                    "The manifest list has a null in place of {}",
                    field.name()
                )))
            };
        };
        match field {
            Field::Length => file.manifest_length = value,
            Field::SpecId => file.partition_spec_id = value.try_into()?,
            Field::Content => file.content = i32::try_from(value)?.try_into()?,
            Field::SequenceNumber => file.sequence_number = value,
            Field::MinSequenceNumber => file.min_sequence_number = value,
            Field::SnapshotId => file.added_snapshot_id = value,
            Field::AddedFiles => file.added_files_count = Some(file_count(value)?),
            Field::ExistingFiles => file.existing_files_count = Some(file_count(value)?),
            Field::DeletedFiles => file.deleted_files_count = Some(file_count(value)?),
            Field::AddedRows => file.added_rows_count = Some(value.try_into()?),
            Field::ExistingRows => file.existing_rows_count = Some(value.try_into()?),
            Field::DeletedRows => file.deleted_rows_count = Some(value.try_into()?),
            Field::FirstRowId => file.first_row_id = Some(value.try_into()?),
            Field::Path | Field::KeyMetadata | Field::Partitions => {}
        }
        Ok(())
    }
}

fn file_count(value: i64) -> Result<u32> {
    Ok(u32::try_from(i32::try_from(value)?)?)
}

struct ListPlan {
    schema: WriterSchema,
    entry: Fit<EntryPlan>,
}

pub(super) fn read_list(bytes: &[u8], version: FormatVersion) -> Result<ManifestList> {
    let plans = match version {
        FormatVersion::V1 => &PLANS_V1,
        FormatVersion::V2 => &PLANS_V2,
        FormatVersion::V3 => &PLANS_V3,
    };
    let file = Container::open(bytes)?;
    let text = file.header().schema()?;
    let plan = match plans.get(&[Some(text)]) {
        Some(plan) => plan,
        None => {
            let schema = WriterSchema::parse(text)?;
            let entry = EntryPlan::fit(&schema, version);
            let plan = Arc::new(ListPlan { schema, entry });
            plans.keep(&[Some(text)], &plan);
            plan
        }
    };
    let entries = file.read_entries(|decoder| {
        let entry = plan
            .entry
            .as_ref()
            .map_err(|reason| invalid(reason.as_str()))?;
        entry.read(&plan.schema, decoder)
    })?;
    Ok(ManifestList { entries })
}

pub(super) fn put_manifest(
    out: &mut Vec<u8>,
    file: &ManifestFile,
    version: FormatVersion,
) -> Result<()> {
    put_bytes(out, file.manifest_path.as_bytes());
    put_long(out, file.manifest_length);
    put_long(out, i64::from(file.partition_spec_id));
    let file_counts = [
        (file.added_files_count, "added_files_count"),
        (file.existing_files_count, "existing_files_count"),
        (file.deleted_files_count, "deleted_files_count"),
    ];
    let row_counts = [
        (file.added_rows_count, "added_rows_count"),
        (file.existing_rows_count, "existing_rows_count"),
        (file.deleted_rows_count, "deleted_rows_count"),
    ];
    if version == FormatVersion::V1 {
        put_long(out, file.added_snapshot_id);
        for (count, _) in file_counts {
            let count = count.map(i32::try_from).transpose()?;
            put_optional(out, count.map(i64::from), put_long);
        }
        for (count, _) in row_counts {
            put_optional(out, count.map(i64::try_from).transpose()?, put_long);
        }
    } else {
        put_long(out, file.content as i64);
        put_long(out, file.sequence_number);
        put_long(out, file.min_sequence_number);
        put_long(out, file.added_snapshot_id);
        for (count, name) in file_counts {
            put_long(out, i32::try_from(known(count, name, version)?)?.into());
        }
        for (count, name) in row_counts {
            put_long(out, known(count, name, version)?.try_into()?);
        }
    }
    put_optional(out, file.partitions.as_deref(), put_summaries);
    let key_metadata = file.key_metadata.as_deref().filter(|key| !key.is_empty());
    put_optional(out, key_metadata, put_bytes);
    if version == FormatVersion::V3 {
        let first_row_id = file.first_row_id.map(i64::try_from).transpose()?;
        put_optional(out, first_row_id, put_long);
    }
    Ok(())
}

fn known<T>(count: Option<T>, name: &str, version: FormatVersion) -> Result<T> {
    count.ok_or_else(|| {
        invalid(format!(
            "{name} is required in a manifest list of version {}",
            version as u8
        ))
    })
}

fn put_summaries(out: &mut Vec<u8>, summaries: &[FieldSummary]) {
    for block in summaries.chunks(LARGEST_ITEM_BLOCK) {
        put_long(out, block.len() as i64);
        for summary in block {
            out.push(u8::from(summary.contains_null));
            put_optional(out, summary.contains_nan, |out, nan| {
                out.push(u8::from(nan));
            });
            put_optional(out, summary.lower_bound.as_deref(), |out, bound| {
                put_bytes(out, bound);
            });
            put_optional(out, summary.upper_bound.as_deref(), |out, bound| {
                put_bytes(out, bound);
            });
        }
    }
    put_long(out, 0);
}
