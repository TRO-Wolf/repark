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
use std::sync::Arc;

use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, FieldSummary, FormatVersion, ListType,
    Literal, ManifestContentType, ManifestEntry, ManifestFile, ManifestMetadata, ManifestStatus,
    MapType, NestedField, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, Struct,
    StructType, Transform, Type,
};

pub(crate) struct Random(u64);

impl Random {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    pub(crate) fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit as u64) as usize
    }

    pub(crate) fn one_in(&mut self, chance: usize) -> bool {
        self.below(chance) == 0
    }

    pub(crate) fn pick<'a, T>(&mut self, choices: &'a [T]) -> &'a T {
        &choices[self.below(choices.len())]
    }

    pub(crate) fn maybe<T>(&mut self, make: impl FnOnce(&mut Self) -> T) -> Option<T> {
        (!self.one_in(3)).then(|| make(self))
    }

    pub(crate) fn many<T>(&mut self, limit: usize, mut make: impl FnMut(&mut Self) -> T) -> Vec<T> {
        (0..self.below(limit + 1)).map(|_| make(self)).collect()
    }

    pub(crate) fn long(&mut self) -> i64 {
        let value = self.next() as i64;
        match self.below(6) {
            0 => 0,
            1 => value % 64,
            2 => value % 10_000,
            3 => *self.pick(&[i64::MIN, i64::MAX, -1, 1, 63, 64, -64, -65]),
            _ => value >> self.below(63),
        }
    }

    pub(crate) fn natural(&mut self) -> u64 {
        self.long() as u64 >> 1
    }

    pub(crate) fn int(&mut self) -> i32 {
        self.long() as i32
    }

    pub(crate) fn bytes(&mut self, limit: usize) -> Vec<u8> {
        self.many(limit, |random| random.next() as u8)
    }

    pub(crate) fn text(&mut self, limit: usize) -> String {
        const LETTERS: [char; 16] = [
            'a', 'b', 'Z', '0', '/', ' ', '=', '%', '"', '\\', '\n', '\0', 'é', '日', '😀',
            '\u{7f}',
        ];
        self.many(limit, |random| *random.pick(&LETTERS))
            .into_iter()
            .collect()
    }
}

const DECIMALS: [(u32, u32); 6] = [(1, 0), (9, 2), (18, 6), (19, 0), (38, 10), (38, 38)];

pub(crate) fn primitive_types() -> Vec<PrimitiveType> {
    let mut types = vec![
        PrimitiveType::Boolean,
        PrimitiveType::Int,
        PrimitiveType::Long,
        PrimitiveType::Float,
        PrimitiveType::Double,
        PrimitiveType::Date,
        PrimitiveType::Time,
        PrimitiveType::Timestamp,
        PrimitiveType::Timestamptz,
        PrimitiveType::TimestampNs,
        PrimitiveType::TimestamptzNs,
        PrimitiveType::String,
        PrimitiveType::Uuid,
        PrimitiveType::Fixed(1),
        PrimitiveType::Fixed(16),
        PrimitiveType::Fixed(20),
        PrimitiveType::Binary,
    ];
    types.extend(DECIMALS.map(|(precision, scale)| PrimitiveType::Decimal { precision, scale }));
    types
}

pub(crate) fn literal(random: &mut Random, kind: &PrimitiveType) -> PrimitiveLiteral {
    let float = |random: &mut Random| match random.below(8) {
        0 => f64::NAN,
        1 => f64::INFINITY,
        2 => f64::NEG_INFINITY,
        3 => -0.0,
        4 => 0.0,
        _ => f64::from_bits(random.next()),
    };
    match kind {
        PrimitiveType::Boolean => PrimitiveLiteral::Boolean(random.one_in(2)),
        PrimitiveType::Int | PrimitiveType::Date => PrimitiveLiteral::Int(random.int()),
        PrimitiveType::Long
        | PrimitiveType::Time
        | PrimitiveType::Timestamp
        | PrimitiveType::Timestamptz
        | PrimitiveType::TimestampNs
        | PrimitiveType::TimestamptzNs => PrimitiveLiteral::Long(random.long()),
        PrimitiveType::Float => PrimitiveLiteral::Float((float(random) as f32).into()),
        PrimitiveType::Double => PrimitiveLiteral::Double(float(random).into()),
        PrimitiveType::String => PrimitiveLiteral::String(random.text(30)),
        PrimitiveType::Uuid => {
            PrimitiveLiteral::UInt128((u128::from(random.next()) << 64) | u128::from(random.next()))
        }
        PrimitiveType::Fixed(size) => {
            PrimitiveLiteral::Binary((0..*size).map(|_| random.next() as u8).collect())
        }
        PrimitiveType::Binary => PrimitiveLiteral::Binary(random.bytes(40)),
        PrimitiveType::Decimal { precision, .. } => {
            let limit = 10_i128.pow(*precision);
            let value = ((i128::from(random.long()) << 64) ^ i128::from(random.long())) % limit;
            PrimitiveLiteral::Int128(match random.below(6) {
                0 => limit - 1,
                1 => 1 - limit,
                2 => 0,
                _ => value,
            })
        }
        PrimitiveType::Unknown => panic!("the unknown type has no value"),
    }
}

const COLUMN_NAMES: [&str; 14] = [
    "plain",
    "Upper",
    "a b",
    "é",
    "1st",
    "x-y",
    "日本",
    "😀",
    "a.b",
    "q\"q",
    "back\\slash",
    "_",
    "tab\t",
    "ß",
];

pub(crate) fn table_schema(random: &mut Random) -> Arc<Schema> {
    let types = primitive_types();
    let mut names = COLUMN_NAMES.to_vec();
    let columns = 1 + random.below(COLUMN_NAMES.len());
    let mut fields = Vec::new();
    for id in 1..=columns as i32 {
        let name = names.swap_remove(random.below(names.len()));
        let kind = Type::Primitive(random.pick(&types).clone());
        fields.push(Arc::new(NestedField::new(id, name, kind, random.one_in(4))));
    }
    let leaf = |id, random: &mut Random| {
        let kind = Type::Primitive(random.pick(&types).clone());
        Arc::new(NestedField::optional(id, format!("n{id}"), kind))
    };
    if random.one_in(2) {
        let nested = StructType::new(vec![leaf(101, random), leaf(102, random)]);
        fields.push(Arc::new(NestedField::optional(
            100,
            "nested",
            Type::Struct(nested),
        )));
    }
    if random.one_in(3) {
        let element_field = Arc::new(NestedField::list_element(
            104,
            Type::Primitive(PrimitiveType::String),
            false,
        ));
        fields.push(Arc::new(NestedField::optional(
            103,
            "items",
            Type::List(ListType { element_field }),
        )));
    }
    if random.one_in(3) {
        let key = NestedField::map_key_element(106, Type::Primitive(PrimitiveType::String));
        let value =
            NestedField::map_value_element(107, Type::Primitive(PrimitiveType::Long), false);
        fields.push(Arc::new(NestedField::optional(
            105,
            "pairs",
            Type::Map(MapType {
                key_field: Arc::new(key),
                value_field: Arc::new(value),
            }),
        )));
    }
    Arc::new(
        Schema::builder()
            .with_schema_id(random.below(4) as i32)
            .with_fields(fields)
            .build()
            .unwrap(),
    )
}

fn partition_spec(random: &mut Random, schema: &Arc<Schema>) -> PartitionSpec {
    let mut fields = Vec::new();
    for column in schema.as_struct().fields() {
        let Some(kind) = column.field_type.as_primitive_type() else {
            continue;
        };
        if !random.one_in(3) {
            continue;
        }
        let transforms = [
            Transform::Identity,
            Transform::Void,
            Transform::Bucket(7),
            Transform::Truncate(5),
            Transform::Year,
            Transform::Month,
            Transform::Day,
            Transform::Hour,
        ];
        let transform = *random.pick(&transforms);
        let kind = Type::Primitive(kind.clone());
        let transform = match transform.result_type(&kind) {
            Ok(_) => transform,
            Err(_) => Transform::Identity,
        };
        let name = match transform {
            Transform::Identity => column.name.clone(),
            _ => format!("{} {transform}", column.name),
        };
        fields.push((column.name.clone(), name, transform));
    }
    let mut builder = PartitionSpec::builder(schema.clone()).with_spec_id(random.below(5) as i32);
    for (column, name, transform) in fields {
        builder = builder
            .add_partition_field(column, name, transform)
            .unwrap();
    }
    builder.build().unwrap()
}

pub(crate) fn metadata(random: &mut Random, format_version: FormatVersion) -> ManifestMetadata {
    let schema = table_schema(random);
    let partition_spec = partition_spec(random, &schema);
    let deletes = format_version != FormatVersion::V1 && random.one_in(3);
    ManifestMetadata {
        schema_id: schema.schema_id(),
        schema,
        partition_spec,
        format_version,
        content: if deletes {
            ManifestContentType::Deletes
        } else {
            ManifestContentType::Data
        },
    }
}

fn leaves(schema: &Schema) -> Vec<(i32, PrimitiveType)> {
    let mut leaves: Vec<(i32, PrimitiveType)> = (1..=107)
        .filter_map(|id| {
            let field = schema.field_by_id(id)?;
            Some((id, field.field_type.as_primitive_type()?.clone()))
        })
        .collect();
    leaves.push((2_147_483_546, PrimitiveType::String));
    leaves.push((2_147_483_545, PrimitiveType::Long));
    leaves
}

fn counts(random: &mut Random, ids: &[(i32, PrimitiveType)]) -> HashMap<i32, u64> {
    if random.one_in(4) {
        return HashMap::new();
    }
    let extra = random.many(2, |random| (random.int(), random.natural()));
    let known = ids
        .iter()
        .filter_map(|(id, _)| Some((*id, random.maybe(Random::natural)?)));
    known.chain(extra).collect()
}

fn bounds(random: &mut Random, ids: &[(i32, PrimitiveType)]) -> HashMap<i32, Datum> {
    if random.one_in(4) {
        return HashMap::new();
    }
    ids.iter()
        .filter_map(|(id, kind)| {
            let value = random.maybe(|random| literal(random, kind))?;
            Some((*id, Datum::new(kind.clone(), value)))
        })
        .collect()
}

fn partition_value(random: &mut Random, kind: &PrimitiveType) -> Option<Literal> {
    let narrow = random.one_in(8);
    random.maybe(|random| {
        Literal::Primitive(match kind {
            PrimitiveType::Long if narrow => literal(random, &PrimitiveType::Int),
            PrimitiveType::Double if narrow => literal(random, &PrimitiveType::Float),
            kind => literal(random, kind),
        })
    })
}

pub(crate) fn data_file(random: &mut Random, metadata: &ManifestMetadata) -> DataFile {
    let partition_type = metadata
        .partition_spec
        .partition_type(&metadata.schema)
        .unwrap();
    let ids = leaves(&metadata.schema);
    let formats = [
        DataFileFormat::Parquet,
        DataFileFormat::Avro,
        DataFileFormat::Orc,
        DataFileFormat::Puffin,
    ];
    DataFile {
        content: match metadata.content {
            ManifestContentType::Data => DataContentType::Data,
            ManifestContentType::Deletes => *random.pick(&[
                DataContentType::PositionDeletes,
                DataContentType::EqualityDeletes,
            ]),
        },
        file_path: random.text(120),
        file_format: *random.pick(&formats),
        partition: Struct::from_iter(
            partition_type.fields().iter().map(|field| {
                partition_value(random, field.field_type.as_primitive_type().unwrap())
            }),
        ),
        record_count: random.natural(),
        file_size_in_bytes: random.natural(),
        column_sizes: counts(random, &ids),
        value_counts: counts(random, &ids),
        null_value_counts: counts(random, &ids),
        nan_value_counts: counts(random, &ids),
        lower_bounds: bounds(random, &ids),
        upper_bounds: bounds(random, &ids),
        key_metadata: random.maybe(|random| random.bytes(20)),
        split_offsets: random.maybe(|random| random.many(5, Random::long)),
        equality_ids: random.maybe(|random| random.many(3, Random::int)),
        sort_order_id: random.maybe(Random::int),
        partition_spec_id: metadata.partition_spec.spec_id(),
        first_row_id: random.maybe(Random::long),
        referenced_data_file: random.maybe(|random| random.text(40)),
        content_offset: random.maybe(Random::long),
        content_size_in_bytes: random.maybe(Random::long),
    }
}

pub(crate) fn entry(random: &mut Random, metadata: &ManifestMetadata) -> ManifestEntry {
    ManifestEntry {
        status: *random.pick(&[
            ManifestStatus::Added,
            ManifestStatus::Existing,
            ManifestStatus::Deleted,
        ]),
        snapshot_id: random.maybe(Random::long),
        sequence_number: random.maybe(Random::long),
        file_sequence_number: random.maybe(Random::long),
        data_file: data_file(random, metadata),
    }
}

pub(crate) fn entries(random: &mut Random, metadata: &ManifestMetadata) -> Vec<ManifestEntry> {
    let count = match random.below(12) {
        0 => 0,
        1 => 60,
        _ => 1 + random.below(5),
    };
    (0..count).map(|_| entry(random, metadata)).collect()
}

pub(crate) fn manifest_file(random: &mut Random, version: FormatVersion) -> ManifestFile {
    let nullable = version == FormatVersion::V1;
    let files = |random: &mut Random| {
        let count = random.natural() as u32 >> 1;
        (!nullable || !random.one_in(4)).then_some(count)
    };
    let rows = |random: &mut Random| {
        let count = random.natural();
        (!nullable || !random.one_in(4)).then_some(count)
    };
    let summaries = if random.one_in(200) { 2_100 } else { 5 };
    ManifestFile {
        manifest_path: random.text(100),
        manifest_length: random.long(),
        partition_spec_id: random.int(),
        content: if nullable || random.one_in(2) {
            ManifestContentType::Data
        } else {
            ManifestContentType::Deletes
        },
        sequence_number: if nullable { 0 } else { random.long() },
        min_sequence_number: if nullable { 0 } else { random.long() },
        added_snapshot_id: random.long(),
        added_files_count: files(random),
        existing_files_count: files(random),
        deleted_files_count: files(random),
        added_rows_count: rows(random),
        existing_rows_count: rows(random),
        deleted_rows_count: rows(random),
        partitions: random.maybe(|random| {
            random.many(summaries, |random| FieldSummary {
                contains_null: random.one_in(2),
                contains_nan: random.maybe(|random| random.one_in(2)),
                lower_bound: random.maybe(|random| random.bytes(20).into()),
                upper_bound: random.maybe(|random| random.bytes(20).into()),
            })
        }),
        key_metadata: random.maybe(|random| random.bytes(10)),
        first_row_id: (version == FormatVersion::V3)
            .then(|| random.maybe(Random::natural))
            .flatten(),
    }
}
