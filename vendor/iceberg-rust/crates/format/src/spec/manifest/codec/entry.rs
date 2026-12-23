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
use repark_avro::schema::{NodeId, WriterSchema};
use repark_avro::source::{Fit, Integer, Slot, Wanted, fit_record, match_fields};
use repark_iceberg_error::Result;

use super::data_file::DataFilePlan;
use super::{invalid, required};
use crate::spec::manifest::{ManifestEntry, ManifestMetadata};
use crate::spec::{FormatVersion, INITIAL_SEQUENCE_NUMBER, StructType};

const FIELDS: [(&[&str], i32); 5] = [
    (&["status"], 0),
    (&["snapshot_id"], 1),
    (&["data_file"], 2),
    (&["sequence_number"], 3),
    (&["file_sequence_number"], 4),
];

const V1_FIELDS: usize = 3;

#[derive(Clone, Debug)]
enum Step {
    Skip(NodeId),
    Status(Slot<Integer>),
    SnapshotId(Slot<Integer>),
    DataFile(Box<Slot<DataFilePlan>>),
    SequenceNumber(Slot<Integer>),
    FileSequenceNumber(Slot<Integer>),
}

#[derive(Clone, Debug)]
pub(super) struct EntryPlan {
    version: FormatVersion,
    steps: Vec<Step>,
}

impl EntryPlan {
    pub(super) fn fit(
        schema: &WriterSchema,
        partition_type: &StructType,
        version: FormatVersion,
    ) -> Fit<Self> {
        let written = fit_record(schema.node(schema.root()))?;
        let wanted = FIELDS.map(|(names, id)| Wanted {
            names,
            field_id: Some(id),
        });
        let v1 = version == FormatVersion::V1;
        let wanted = if v1 { &wanted[..V1_FIELDS] } else { &wanted };
        let matched = match_fields(written, wanted);
        for (position, (names, id)) in FIELDS.iter().enumerate() {
            let needed = matches!(id, 0 | 2) || (v1 && *id == 1);
            if needed && !matched.contains(&Some(position)) {
                return Err(format!("The manifest has no field '{}' ({id})", names[0]));
            }
        }
        let steps = written
            .iter()
            .zip(matched)
            .map(|(field, position)| {
                let integer = || Slot::build(schema, field.node, Integer::fit);
                match position {
                    Some(0) => Step::Status(integer()),
                    Some(1) => Step::SnapshotId(integer()),
                    Some(2) => Step::DataFile(Box::new(Slot::build(schema, field.node, |node| {
                        DataFilePlan::fit(schema, node, partition_type, version)
                    }))),
                    Some(3) => Step::SequenceNumber(integer()),
                    Some(4) => Step::FileSequenceNumber(integer()),
                    _ => Step::Skip(field.node),
                }
            })
            .collect();
        Ok(Self { version, steps })
    }

    pub(super) fn read(
        &self,
        schema: &WriterSchema,
        metadata: &ManifestMetadata,
        decoder: &mut Decoder<'_>,
    ) -> Result<ManifestEntry> {
        let mut status = None;
        let mut snapshot_id = None;
        let mut sequence_number = None;
        let mut file_sequence_number = None;
        let mut data_file = None;
        for step in &self.steps {
            match step {
                Step::Skip(node) => schema.skip(*node, decoder)?,
                Step::Status(slot) => status = slot.read(decoder, Integer::read_int)?,
                Step::SnapshotId(slot) => snapshot_id = slot.read(decoder, Integer::read)?,
                Step::SequenceNumber(slot) => {
                    sequence_number = slot.read(decoder, Integer::read)?;
                }
                Step::FileSequenceNumber(slot) => {
                    file_sequence_number = slot.read(decoder, Integer::read)?;
                }
                Step::DataFile(slot) => {
                    data_file = slot.read(decoder, |plan, decoder| {
                        plan.read(
                            schema,
                            &metadata.schema,
                            metadata.partition_spec.spec_id(),
                            decoder,
                        )
                    })?;
                }
            }
        }
        if self.version == FormatVersion::V1 {
            if snapshot_id.is_none() {
                return Err(invalid(
                    "An entry of a version 1 manifest has no snapshot id",
                ));
            }
            sequence_number = Some(INITIAL_SEQUENCE_NUMBER);
            file_sequence_number = Some(INITIAL_SEQUENCE_NUMBER);
        }
        Ok(ManifestEntry {
            status: required(status, "status")?.try_into()?,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            data_file: required(data_file, "data_file")?,
        })
    }
}
