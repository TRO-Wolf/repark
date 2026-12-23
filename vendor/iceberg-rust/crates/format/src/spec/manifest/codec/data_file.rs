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

use repark_avro::decode::Decoder;
use repark_avro::schema::{Node, NodeId, WriterSchema};
use repark_avro::source::{Binary, Fit, Integer, List, Slot, Wanted, fit_record, match_fields};
use repark_iceberg_error::Result;

use super::partition::PartitionPlan;
use super::required;
use super::stats::{Bounds, Counts, fit_bounds, fit_counts, read_bounds, read_counts};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, Schema, Struct, StructType,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Field {
    Content,
    FilePath,
    FileFormat,
    Partition,
    RecordCount,
    FileSize,
    ColumnSizes,
    ValueCounts,
    NullValueCounts,
    NanValueCounts,
    LowerBounds,
    UpperBounds,
    KeyMetadata,
    SplitOffsets,
    EqualityIds,
    SortOrderId,
    FirstRowId,
    ReferencedDataFile,
    ContentOffset,
    ContentSize,
}

struct Known {
    field: Field,
    name: &'static str,
    id: i32,
    required: bool,
    in_v1: bool,
}

const fn known(field: Field, name: &'static str, id: i32, required: bool, in_v1: bool) -> Known {
    Known {
        field,
        name,
        id,
        required,
        in_v1,
    }
}

const FIELDS: [Known; 20] = [
    known(Field::Content, "content", 134, false, false),
    known(Field::FilePath, "file_path", 100, true, true),
    known(Field::FileFormat, "file_format", 101, true, true),
    known(Field::Partition, "partition", 102, true, true),
    known(Field::RecordCount, "record_count", 103, true, true),
    known(Field::FileSize, "file_size_in_bytes", 104, true, true),
    known(Field::ColumnSizes, "column_sizes", 108, false, true),
    known(Field::ValueCounts, "value_counts", 109, false, true),
    known(
        Field::NullValueCounts,
        "null_value_counts",
        110,
        false,
        true,
    ),
    known(Field::NanValueCounts, "nan_value_counts", 137, false, true),
    known(Field::LowerBounds, "lower_bounds", 125, false, true),
    known(Field::UpperBounds, "upper_bounds", 128, false, true),
    known(Field::KeyMetadata, "key_metadata", 131, false, true),
    known(Field::SplitOffsets, "split_offsets", 132, false, true),
    known(Field::EqualityIds, "equality_ids", 135, false, false),
    known(Field::SortOrderId, "sort_order_id", 140, false, true),
    known(Field::FirstRowId, "first_row_id", 142, false, false),
    known(
        Field::ReferencedDataFile,
        "referenced_data_file",
        143,
        false,
        false,
    ),
    known(Field::ContentOffset, "content_offset", 144, false, false),
    known(
        Field::ContentSize,
        "content_size_in_bytes",
        145,
        false,
        false,
    ),
];

#[derive(Clone, Debug)]
enum Step {
    Skip(NodeId),
    Content(Slot<Integer>),
    FilePath(Slot<Binary>),
    FileFormat(Slot<Binary>),
    Partition(Slot<PartitionPlan>),
    RecordCount(Slot<Integer>),
    FileSize(Slot<Integer>),
    ColumnSizes(Slot<Counts>),
    ValueCounts(Slot<Counts>),
    NullValueCounts(Slot<Counts>),
    NanValueCounts(Slot<Counts>),
    LowerBounds(Slot<Bounds>),
    UpperBounds(Slot<Bounds>),
    KeyMetadata(Slot<Binary>),
    SplitOffsets(Slot<List<Integer>>),
    EqualityIds(Slot<List<Integer>>),
    SortOrderId(Slot<Integer>),
    FirstRowId(Slot<Integer>),
    ReferencedDataFile(Slot<Binary>),
    ContentOffset(Slot<Integer>),
    ContentSize(Slot<Integer>),
}

impl Step {
    fn build(
        schema: &WriterSchema,
        node: NodeId,
        field: Field,
        partition_type: &StructType,
    ) -> Self {
        let integer = || Slot::build(schema, node, Integer::fit);
        let text = || Slot::build(schema, node, Binary::fit_text);
        let integers = || Slot::build(schema, node, |node| List::fit(schema, node, Integer::fit));
        let counts =
            |key, value| Slot::build(schema, node, |node| fit_counts(schema, node, (key, value)));
        let bounds =
            |key, value| Slot::build(schema, node, |node| fit_bounds(schema, node, (key, value)));
        match field {
            Field::Content => Self::Content(integer()),
            Field::FilePath => Self::FilePath(text()),
            Field::FileFormat => Self::FileFormat(text()),
            Field::Partition => Self::Partition(Slot::build(schema, node, |node| {
                PartitionPlan::fit(schema, fit_record(node)?, partition_type)
            })),
            Field::RecordCount => Self::RecordCount(integer()),
            Field::FileSize => Self::FileSize(integer()),
            Field::ColumnSizes => Self::ColumnSizes(counts(117, 118)),
            Field::ValueCounts => Self::ValueCounts(counts(119, 120)),
            Field::NullValueCounts => Self::NullValueCounts(counts(121, 122)),
            Field::NanValueCounts => Self::NanValueCounts(counts(138, 139)),
            Field::LowerBounds => Self::LowerBounds(bounds(126, 127)),
            Field::UpperBounds => Self::UpperBounds(bounds(129, 130)),
            Field::KeyMetadata => Self::KeyMetadata(Slot::build(schema, node, Binary::fit)),
            Field::SplitOffsets => Self::SplitOffsets(integers()),
            Field::EqualityIds => Self::EqualityIds(integers()),
            Field::SortOrderId => Self::SortOrderId(integer()),
            Field::FirstRowId => Self::FirstRowId(integer()),
            Field::ReferencedDataFile => Self::ReferencedDataFile(text()),
            Field::ContentOffset => Self::ContentOffset(integer()),
            Field::ContentSize => Self::ContentSize(integer()),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct DataFilePlan {
    steps: Vec<Step>,
}

impl DataFilePlan {
    pub(super) fn fit(
        schema: &WriterSchema,
        node: &Node,
        partition_type: &StructType,
        version: FormatVersion,
    ) -> Fit<Self> {
        let written = fit_record(node)?;
        let known: Vec<&Known> = FIELDS
            .iter()
            .filter(|known| known.in_v1 || version != FormatVersion::V1)
            .collect();
        let names: Vec<[&str; 1]> = known.iter().map(|known| [known.name]).collect();
        let wanted: Vec<Wanted<'_>> = known
            .iter()
            .zip(&names)
            .map(|(known, names)| Wanted {
                names,
                field_id: Some(known.id),
            })
            .collect();
        let matched = match_fields(written, &wanted);
        for (position, known) in known.iter().enumerate() {
            if known.required && !matched.contains(&Some(position)) {
                return Err(format!(
                    "The manifest has no field '{}' ({})",
                    known.name, known.id
                ));
            }
        }
        let steps = written
            .iter()
            .zip(matched)
            .map(
                |(field, position)| match position.and_then(|position| known.get(position)) {
                    None => Step::Skip(field.node),
                    Some(known) => Step::build(schema, field.node, known.field, partition_type),
                },
            )
            .collect();
        Ok(Self { steps })
    }

    pub(super) fn read(
        &self,
        schema: &WriterSchema,
        table_schema: &Schema,
        partition_spec_id: i32,
        decoder: &mut Decoder<'_>,
    ) -> Result<DataFile> {
        let mut file = DataFile {
            content: DataContentType::Data,
            file_path: String::new(),
            file_format: DataFileFormat::Parquet,
            partition: Struct::empty(),
            record_count: 0,
            file_size_in_bytes: 0,
            column_sizes: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            nan_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            key_metadata: None,
            split_offsets: None,
            equality_ids: None,
            sort_order_id: None,
            partition_spec_id,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let counts = |slot: &Slot<Counts>, decoder: &mut Decoder<'_>| {
            slot.read(decoder, |counts, decoder| {
                read_counts(counts, schema, decoder)
            })
            .map(Option::unwrap_or_default)
        };
        let bounds = |slot: &Slot<Bounds>, decoder: &mut Decoder<'_>| {
            slot.read(decoder, |bounds, decoder| {
                read_bounds(bounds, schema, table_schema, decoder)
            })
            .map(Option::unwrap_or_default)
        };
        for step in &self.steps {
            match step {
                Step::Skip(node) => schema.skip(*node, decoder)?,
                Step::Content(slot) => {
                    let content = slot.read(decoder, Integer::read_int)?;
                    file.content = required(content, "content")?.try_into()?;
                }
                Step::FilePath(slot) => {
                    let path = slot.read(decoder, Binary::read_text)?;
                    file.file_path = required(path, "file_path")?.to_string();
                }
                Step::FileFormat(slot) => {
                    let format = slot.read(decoder, Binary::read_text)?;
                    file.file_format = read_format(required(format, "file_format")?)?;
                }
                Step::Partition(slot) => {
                    let partition =
                        slot.read(decoder, |plan, decoder| plan.read(schema, decoder))?;
                    file.partition = required(partition, "partition")?;
                }
                Step::RecordCount(slot) => {
                    let count = slot.read(decoder, Integer::read)?;
                    file.record_count = required(count, "record_count")?.try_into()?;
                }
                Step::FileSize(slot) => {
                    let size = slot.read(decoder, Integer::read)?;
                    file.file_size_in_bytes = required(size, "file_size_in_bytes")?.try_into()?;
                }
                Step::ColumnSizes(slot) => file.column_sizes = counts(slot, decoder)?,
                Step::ValueCounts(slot) => file.value_counts = counts(slot, decoder)?,
                Step::NullValueCounts(slot) => file.null_value_counts = counts(slot, decoder)?,
                Step::NanValueCounts(slot) => file.nan_value_counts = counts(slot, decoder)?,
                Step::LowerBounds(slot) => file.lower_bounds = bounds(slot, decoder)?,
                Step::UpperBounds(slot) => file.upper_bounds = bounds(slot, decoder)?,
                Step::KeyMetadata(slot) => {
                    file.key_metadata = slot.read(decoder, Binary::read)?.map(<[u8]>::to_vec);
                }
                Step::SplitOffsets(slot) => {
                    file.split_offsets = slot.read(decoder, |offsets, decoder| {
                        read_list(offsets, decoder, Integer::read)
                    })?;
                }
                Step::EqualityIds(slot) => {
                    file.equality_ids = slot.read(decoder, |ids, decoder| {
                        read_list(ids, decoder, Integer::read_int)
                    })?;
                }
                Step::SortOrderId(slot) => {
                    file.sort_order_id = slot.read(decoder, Integer::read_int)?;
                }
                Step::FirstRowId(slot) => {
                    file.first_row_id = slot.read(decoder, Integer::read)?;
                }
                Step::ReferencedDataFile(slot) => {
                    file.referenced_data_file =
                        slot.read(decoder, Binary::read_text)?.map(str::to_string);
                }
                Step::ContentOffset(slot) => {
                    file.content_offset = slot.read(decoder, Integer::read)?;
                }
                Step::ContentSize(slot) => {
                    file.content_size_in_bytes = slot.read(decoder, Integer::read)?;
                }
            }
        }
        Ok(file)
    }
}

fn read_list<'a, T>(
    list: &List<Integer>,
    decoder: &mut Decoder<'a>,
    read: impl Fn(&Integer, &mut Decoder<'a>) -> Result<T>,
) -> Result<Vec<T>> {
    list.read(decoder, Vec::with_capacity, |items, item, decoder| {
        items.push(read(item, decoder)?);
        Ok(())
    })
}

fn read_format(name: &str) -> Result<DataFileFormat> {
    if name.eq_ignore_ascii_case("parquet") {
        Ok(DataFileFormat::Parquet)
    } else {
        name.parse()
    }
}
