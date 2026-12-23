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

use std::collections::HashSet;
use std::sync::Arc;

use apache_avro::{Codec, ZstandardSettings};

use super::generator::{Random, data_file, entries, entry, metadata};
use super::{assert_same_file, assert_same_read, assert_same_result, cases, encode, layout};
use crate::spec::manifest::codec::{encode_data_files, read_data_files, read_manifest};
use crate::spec::manifest::oracle;
use crate::spec::{
    FormatVersion, ManifestContentType, ManifestMetadata, NestedField, PartitionSpec,
    PrimitiveLiteral, PrimitiveType, Schema, Struct, StructType, Transform, Type,
};

fn repeats_a_fixed_type(metadata: &ManifestMetadata) -> bool {
    let mut sizes = HashSet::new();
    let partition_type = metadata
        .partition_spec
        .partition_type(&metadata.schema)
        .unwrap();
    partition_type.fields().iter().any(|field| {
        matches!(*field.field_type, Type::Primitive(PrimitiveType::Fixed(size)) if !sizes.insert(size))
    })
}

fn check(version: FormatVersion, seeds: std::ops::Range<u64>) {
    let mut written = 0;
    let mut refused = 0;
    let mut entry_count = 0;
    for seed in seeds {
        let random = &mut Random::new(seed << 2 | version as u64);
        let metadata = metadata(random, version);
        let entries = entries(random, &metadata);
        let context = format!("manifest of version {}, seed {seed}", version as u8);
        let old = oracle::write_manifest(&metadata, entries.clone(), Codec::Null);
        let new = encode(&metadata, &entries);
        let (old, new) = match (old, new) {
            (Ok(old), Ok(new)) => (old, new),
            (Err(old), Err(new)) => {
                assert_eq!(old.kind(), new.kind(), "{context}: {old} {new}");
                refused += 1;
                continue;
            }
            (old, new) => panic!("{context}: old {:?}, new {:?}", old.err(), new.err()),
        };
        assert_same_file(&old, &new, &context);
        if repeats_a_fixed_type(&metadata) {
            assert!(entries.is_empty(), "{context}");
            assert!(oracle::read_manifest(&new, None).is_err(), "{context}");
            assert_eq!(read_manifest(&new, None).unwrap().0, metadata, "{context}");
            continue;
        }
        let codec = *random.pick(&[
            Codec::Deflate(Default::default()),
            Codec::Zstandard(ZstandardSettings::new(3)),
        ]);
        let packed = oracle::write_manifest(&metadata, entries.clone(), codec).unwrap();
        for bytes in [&old, &new, &packed] {
            let read = assert_same_read(bytes, &context).unwrap();
            assert_eq!(read.0, metadata, "{context}");
            assert_eq!(read.1.len(), entries.len(), "{context}");
        }
        written += 1;
        entry_count += entries.len();
    }
    println!(
        "version {}: {written} manifests with {entry_count} entries equal, {refused} refused by both",
        version as u8
    );
    assert!(written > refused);
}

#[test]
fn both_routes_write_the_same_v1_manifests_and_read_each_other() {
    check(FormatVersion::V1, cases(150));
}

#[test]
fn both_routes_write_the_same_v2_manifests_and_read_each_other() {
    check(FormatVersion::V2, cases(150));
}

#[test]
fn both_routes_write_the_same_v3_manifests_and_read_each_other() {
    check(FormatVersion::V3, cases(150));
}

#[test]
fn both_routes_close_blocks_at_the_same_entries() {
    let random = &mut Random::new(11);
    let metadata = metadata(random, FormatVersion::V3);
    let entries: Vec<_> = (0..700).map(|_| entry(random, &metadata)).collect();
    let old = oracle::write_manifest(&metadata, entries.clone(), Codec::Null).unwrap();
    let new = encode(&metadata, &entries).unwrap();
    assert_same_file(&old, &new, "a manifest of many blocks");
    assert!(layout(&new).blocks.len() > 10);
}

#[test]
fn both_routes_write_and_read_the_same_data_files() {
    let mut equal = 0;
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        for seed in cases(60) {
            let random = &mut Random::new(seed << 2 | version as u64);
            let metadata = metadata(random, version);
            let files = random.many(4, |random| data_file(random, &metadata));
            let partition_type = metadata
                .partition_spec
                .partition_type(&metadata.schema)
                .unwrap();
            let context = format!("data files of version {}, seed {seed}", version as u8);
            let old = oracle::write_data_files(files.clone(), &partition_type, version);
            let new = encode_data_files(files, &partition_type, version);
            let (Ok(old), Ok(new)) = (&old, &new) else {
                assert_eq!(old.is_err(), new.is_err(), "{context}");
                continue;
            };
            assert_same_file(old, new, &context);
            if repeats_a_fixed_type(&metadata) {
                continue;
            }
            for bytes in [old, new] {
                let schema = &metadata.schema;
                assert_same_result(
                    oracle::read_data_files(
                        &mut bytes.as_slice(),
                        schema,
                        3,
                        &partition_type,
                        version,
                    ),
                    read_data_files(bytes.as_slice(), schema, 3, &partition_type, version),
                    &context,
                )
                .unwrap();
            }
            equal += 1;
        }
    }
    println!("{equal} lists of data files equal");
}

pub(super) fn partitioned_by(types: &[PrimitiveType]) -> ManifestMetadata {
    let fields = types.iter().zip(1..).map(|(kind, id)| {
        let kind = Type::Primitive(kind.clone());
        Arc::new(NestedField::optional(id, format!("c{id}"), kind))
    });
    let schema = Arc::new(Schema::builder().with_fields(fields).build().unwrap());
    let mut spec = PartitionSpec::builder(schema.clone());
    for id in 1..=types.len() {
        let name = format!("c{id}");
        spec = spec
            .add_partition_field(name.clone(), name, Transform::Identity)
            .unwrap();
    }
    ManifestMetadata {
        schema_id: 0,
        schema,
        partition_spec: spec.build().unwrap(),
        format_version: FormatVersion::V2,
        content: ManifestContentType::Data,
    }
}

#[test]
fn two_partition_fields_of_one_fixed_type_are_refused_by_both() {
    let kind = PrimitiveType::Fixed(4);
    let metadata = partitioned_by(&[kind.clone(), kind]);
    let entry = entry(&mut Random::new(5), &metadata);
    let old = oracle::write_manifest(&metadata, [entry.clone()], Codec::Null);
    assert_same_result(old, encode(&metadata, &[entry]), "a repeated fixed type");
}

#[test]
fn two_partition_fields_of_one_decimal_type_repeat_the_type_as_before() {
    let kind = PrimitiveType::Decimal {
        precision: 9,
        scale: 2,
    };
    let metadata = partitioned_by(&[kind.clone(), kind]);
    let entry = entry(&mut Random::new(5), &metadata);
    let old = oracle::write_manifest(&metadata, [entry.clone()], Codec::Null).unwrap();
    let new = encode(&metadata, &[entry]).unwrap();
    assert_same_file(&old, &new, "a repeated decimal type");
    let schema = layout(&new)
        .header
        .into_iter()
        .find_map(|(key, value)| (key == b"avro.schema").then_some(value))
        .unwrap();
    let schema = String::from_utf8(schema).unwrap();
    assert_eq!(schema.matches(r#""name":"decimal_9_2""#).count(), 2);
    assert_same_read(&new, "a repeated decimal type").unwrap();
}

#[test]
fn partition_values_of_the_wrong_kind_are_refused_or_widened_by_both() {
    let kinds = super::generator::primitive_types();
    let random = &mut Random::new(17);
    let mut widened = 0;
    for column in &kinds {
        let metadata = partitioned_by(std::slice::from_ref(column));
        for value_kind in &kinds {
            let mut entry = entry(random, &metadata);
            let value = super::generator::literal(random, value_kind);
            let accepted = column.compatible(&value.promote_to(column));
            entry.data_file.partition =
                Struct::from_iter([Some(crate::spec::Literal::Primitive(value.clone()))]);
            let context = format!("{value:?} in a column of type {column}");
            let new = encode(&metadata, &[entry.clone()]);
            if !accepted {
                assert!(new.is_err(), "{context}");
                continue;
            }
            let fits = !matches!((column, &value), (PrimitiveType::Decimal { .. }, _));
            if fits || column == value_kind {
                let old = oracle::write_manifest(&metadata, [entry], Codec::Null);
                match (old, new) {
                    (Ok(old), Ok(new)) => assert_same_file(&old, &new, &context),
                    (Err(old), Err(new)) => assert_eq!(old.kind(), new.kind(), "{context}"),
                    (old, new) => panic!("{context}: old {:?}, new {:?}", old.err(), new.err()),
                }
            }
            widened += usize::from(!column.compatible(&value));
        }
    }
    assert_eq!(widened, 3);
}

#[test]
fn a_decimal_that_does_not_fit_its_type_is_an_error_and_not_a_crash() {
    let decimal = PrimitiveType::Decimal {
        precision: 9,
        scale: 2,
    };
    let metadata = partitioned_by(&[decimal]);
    for (value, fits) in [
        (i128::from(i32::MAX), true),
        (i128::from(i32::MIN), true),
        (i128::from(i32::MAX) + 1, false),
        (i128::from(i32::MIN) - 1, false),
        (i128::MAX, false),
        (i128::MIN, false),
    ] {
        let mut entry = entry(&mut Random::new(5), &metadata);
        entry.data_file.partition = Struct::from_iter([Some(crate::spec::Literal::Primitive(
            PrimitiveLiteral::Int128(value),
        ))]);
        let new = encode(&metadata, &[entry.clone()]);
        assert_eq!(new.is_ok(), fits, "{value}");
        if fits {
            let old = oracle::write_manifest(&metadata, [entry], Codec::Null).unwrap();
            assert_same_file(&old, &new.unwrap(), "a decimal at its limit");
        }
    }
}

#[test]
fn partition_ids_and_names_that_collide_are_refused_by_both() {
    let field = |id, name: &str| {
        Arc::new(NestedField::optional(
            id,
            name,
            Type::Primitive(PrimitiveType::Int),
        ))
    };
    let types = [
        StructType::new(vec![field(1000, "a b"), field(1001, "a_x20b")]),
        StructType::new(vec![field(1000, "a"), field(1000, "b")]),
        StructType::new(vec![field(133, "a")]),
        StructType::new(vec![field(117, "a")]),
        StructType::new(vec![field(100, "a")]),
        StructType::new(vec![field(1000, "a"), field(1001, "é")]),
    ];
    for (position, partition_type) in types.iter().enumerate() {
        for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            let context = format!("partition type {position}");
            let old = oracle::write_data_files([], partition_type, version);
            let new = encode_data_files([], partition_type, version);
            match (old, new) {
                (Ok(old), Ok(new)) => {
                    assert_eq!(position, 5);
                    assert_same_file(&old, &new, &context);
                }
                (Err(old), Err(new)) => {
                    assert!(position < 5);
                    assert_eq!(old.kind(), new.kind(), "{context}: {old} {new}");
                }
                (old, new) => panic!("{context}: old {:?}, new {:?}", old.err(), new.err()),
            }
        }
    }
}
