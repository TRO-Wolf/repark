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

use std::collections::BTreeSet;

use apache_avro::types::Value;
use apache_avro::{Schema as AvroSchema, Writer};
use repark_avro::encode::{put_bytes, put_long};
use repark_avro::ocf::repair_avro_container;
use repark_iceberg_error::ErrorKind;
use serde_json::{Value as Json, json};

use super::generator::{Random, entries, metadata};
use super::writes::partitioned_by;
use super::{assert_same_read, cases, encode, layout};
use crate::spec::manifest::codec::read_manifest;
use crate::spec::manifest::{ManifestEntry, ManifestMetadata, oracle};
use crate::spec::{FormatVersion, Literal, PrimitiveLiteral, PrimitiveType, Struct};

pub(super) fn header_value(bytes: &[u8], key: &str) -> Vec<u8> {
    layout(bytes)
        .header
        .into_iter()
        .find_map(|(name, value)| (name == key.as_bytes()).then_some(value))
        .unwrap()
}

pub(super) fn with_header_value(bytes: &[u8], key: &str, value: &[u8]) -> Vec<u8> {
    let file = layout(bytes);
    let mut out = b"Obj\x01".to_vec();
    put_long(&mut out, file.header.len() as i64);
    for (name, old) in &file.header {
        put_bytes(&mut out, name);
        put_bytes(&mut out, if name == key.as_bytes() { value } else { old });
    }
    put_long(&mut out, 0);
    out.extend_from_slice(&file.marker);
    for (count, block) in file.blocks {
        put_long(&mut out, count);
        put_bytes(&mut out, &block);
        out.extend_from_slice(&file.marker);
    }
    out
}

fn written_values(bytes: &[u8]) -> (Json, Vec<Value>) {
    let repaired = repair_avro_container(bytes).unwrap();
    let values = apache_avro::Reader::new(repaired.as_ref())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let schema = serde_json::from_slice(&header_value(&repaired, "avro.schema")).unwrap();
    (schema, values)
}

fn write_values(like: &[u8], schema: &Json, values: Vec<Value>) -> Vec<u8> {
    let schema = AvroSchema::parse(schema).unwrap();
    let mut writer = Writer::new(&schema, Vec::new());
    for (key, value) in layout(like).header {
        if !key.starts_with(b"avro.") {
            writer
                .add_user_metadata(String::from_utf8(key).unwrap(), value)
                .unwrap();
        }
    }
    for value in values {
        writer.append(value).unwrap();
    }
    writer.into_inner().unwrap()
}

fn fields(record: &mut Json) -> &mut Vec<Json> {
    record["fields"].as_array_mut().unwrap()
}

fn field<'a>(record: &'a mut Json, name: &str) -> &'a mut Json {
    fields(record)
        .iter_mut()
        .find(|field| field["name"] == name)
        .unwrap()
}

fn unwrapped(value: &Value) -> &Value {
    match value {
        Value::Union(_, inner) => unwrapped(inner),
        value => value,
    }
}

fn invented(random: &mut Random, schema: &Json) -> Value {
    match schema["type"].as_str().or(schema.as_str()) {
        Some("null") => Value::Null,
        Some("boolean") => Value::Boolean(random.one_in(2)),
        Some("int") => Value::Int(random.int()),
        Some("long") => Value::Long(random.long()),
        Some("float") => Value::Float(1.5),
        Some("double") => Value::Double(-2.5),
        Some("bytes") => Value::Bytes(random.bytes(9)),
        Some("string") => Value::String(random.text(9)),
        Some("fixed") => Value::Fixed(3, vec![1, 2, 3]),
        Some("enum") => Value::Enum(1, "B".to_string()),
        Some("array") => {
            Value::Array(random.many(3, |random| fitted(random, None, &schema["items"].clone())))
        }
        Some("map") => Value::Map(
            random
                .many(3, |random| {
                    (random.text(5), fitted(random, None, &schema["values"]))
                })
                .into_iter()
                .collect(),
        ),
        Some("record") => fitted(random, Some(&Value::Record(Vec::new())), schema),
        _ => panic!("no value for {schema}"),
    }
}

fn fitted(random: &mut Random, value: Option<&Value>, schema: &Json) -> Value {
    if let Some(branches) = schema.as_array() {
        let null = branches.iter().position(|branch| branch == "null");
        let is_null = matches!(value.map(unwrapped), Some(Value::Null));
        let branch = match null {
            Some(null) if is_null || (value.is_none() && random.one_in(2)) => null,
            _ => branches.iter().position(|branch| branch != "null").unwrap(),
        };
        let inner = fitted(random, value, &branches[branch]);
        return Value::Union(branch as u32, Box::new(inner));
    }
    let kind = schema["type"].as_str().or(schema.as_str());
    match (value.map(unwrapped), kind) {
        (None, _) => invented(random, schema),
        (Some(Value::Int(value)), Some("long")) => Value::Long(i64::from(*value)),
        (Some(Value::Record(known)), _) => {
            let schema = schema["fields"].as_array().unwrap();
            let values = schema.iter().map(|field| {
                let name = field["name"].as_str().unwrap();
                let value = known.iter().find(|(known, _)| known == name);
                let value = fitted(random, value.map(|(_, value)| value), &field["type"]);
                (name.to_string(), value)
            });
            Value::Record(values.collect())
        }
        (Some(Value::Array(items)), _) => Value::Array(
            items
                .iter()
                .map(|item| fitted(random, Some(item), &schema["items"]))
                .collect(),
        ),
        (Some(value), _) => value.clone(),
    }
}

fn is_nullable(field: &Json) -> bool {
    field["type"]
        .as_array()
        .is_some_and(|branches| branches.iter().any(|branch| branch == "null"))
}

fn unknown_field(random: &mut Random, number: &mut usize) -> Json {
    *number += 1;
    let name = format!("unknown_{number}");
    let types = [
        json!("null"),
        json!("boolean"),
        json!("int"),
        json!("long"),
        json!("float"),
        json!("double"),
        json!("bytes"),
        json!("string"),
        json!({"type": "fixed", "name": format!("fixed_of_{name}"), "size": 3}),
        json!({"type": "enum", "name": format!("enum_of_{name}"), "symbols": ["A", "B"]}),
        json!({"type": "array", "items": ["null", "string"]}),
        json!({"type": "map", "values": {"type": "array", "items": "long"}}),
        json!(["null", "double", "string"]),
        json!({"type": "record", "name": format!("record_of_{name}"), "fields": [
            {"name": "a", "type": "string"},
            {"name": "b", "type": ["null", "int"]},
        ]}),
    ];
    json!({"name": name, "type": random.pick(&types), "field-id": 9_000 + *number})
}

fn evolve(random: &mut Random, record: &mut Json, number: &mut usize) {
    let known: Vec<Json> = fields(record).drain(..).collect();
    let mut evolved = Vec::new();
    for mut field in known {
        let nullable = is_nullable(&field);
        if nullable && random.one_in(6) {
            continue;
        }
        if nullable && random.one_in(3) {
            field["type"].as_array_mut().unwrap().reverse();
            field.as_object_mut().unwrap().remove("default");
        }
        if !nullable && field["name"] != "partition" && random.one_in(4) {
            field["type"] = json!(["null", field["type"]]);
            field.as_object_mut().unwrap().remove("default");
        }
        if field["type"] == "int" && random.one_in(3) {
            field["type"] = json!("long");
            field.as_object_mut().unwrap().remove("default");
        }
        let nested = match &mut field["type"] {
            Json::Array(branches) => branches.iter_mut().find(|branch| branch.is_object()),
            kind => Some(kind),
        };
        if let Some(nested) = nested {
            if nested["type"] == "record" {
                evolve(random, nested, number);
            } else if nested["items"]["type"] == "record" {
                evolve(random, &mut nested["items"], number);
            }
        }
        evolved.push(field);
    }
    while random.one_in(2) {
        let position = random.below(evolved.len() + 1);
        evolved.insert(position, unknown_field(random, number));
    }
    let swaps = if evolved.is_empty() {
        0
    } else {
        random.below(3)
    };
    for _ in 0..swaps {
        let (from, to) = (random.below(evolved.len()), random.below(evolved.len()));
        evolved.swap(from, to);
    }
    *fields(record) = evolved;
}

fn read_evolved(version: FormatVersion, seeds: std::ops::Range<u64>) {
    let mut entry_count = 0;
    let mut files = 0;
    for seed in seeds {
        let random = &mut Random::new(seed << 2 | version as u64);
        let metadata = metadata(random, version);
        let entries = entries(random, &metadata);
        let Ok(bytes) = encode(&metadata, &entries) else {
            continue;
        };
        if oracle::read_manifest(&bytes, None).is_err() {
            continue;
        }
        let (mut schema, values) = written_values(&bytes);
        evolve(random, &mut schema, &mut 0);
        let values = values
            .iter()
            .map(|value| fitted(random, Some(value), &schema))
            .collect();
        let evolved = write_values(&bytes, &schema, values);
        let context = format!("evolved manifest of version {}, seed {seed}", version as u8);
        let read = assert_same_read(&evolved, &context).unwrap();
        assert_eq!(read.1.len(), entries.len());
        entry_count += entries.len();
        files += 1;
    }
    println!(
        "version {}: {files} evolved manifests with {entry_count} entries equal",
        version as u8
    );
}

#[test]
fn both_routes_read_v1_manifests_of_other_writers_alike() {
    read_evolved(FormatVersion::V1, cases(120));
}

#[test]
fn both_routes_read_v2_manifests_of_other_writers_alike() {
    read_evolved(FormatVersion::V2, cases(120));
}

#[test]
fn both_routes_read_v3_manifests_of_other_writers_alike() {
    read_evolved(FormatVersion::V3, cases(120));
}

fn writer_types() -> Vec<(&'static str, Json, Value)> {
    let long = |unit: &str| json!({"type": "long", "logicalType": unit});
    let uuid = "00112233-4455-6677-8899-aabbccddeeff";
    let decimal = |size: usize, precision: usize, scale: usize| {
        json!({"type": "fixed", "name": "d", "size": size, "logicalType": "decimal",
               "precision": precision, "scale": scale})
    };
    let unscaled = |size: usize| Value::Decimal(vec![0x01; size].into());
    vec![
        ("null", json!("null"), Value::Null),
        ("boolean", json!("boolean"), Value::Boolean(true)),
        ("int", json!("int"), Value::Int(7)),
        ("long", json!("long"), Value::Long(7)),
        ("long over int", json!("long"), Value::Long(1 << 32 | 5)),
        ("float", json!("float"), Value::Float(1.5)),
        ("double", json!("double"), Value::Double(1.5)),
        ("double over float", json!("double"), Value::Double(0.1)),
        ("bytes", json!("bytes"), Value::Bytes(b"byte".to_vec())),
        ("string", json!("string"), Value::String("text".into())),
        (
            "string of a uuid",
            json!("string"),
            Value::String(uuid.into()),
        ),
        (
            "fixed 4",
            json!({"type": "fixed", "name": "f", "size": 4}),
            Value::Fixed(4, b"text".to_vec()),
        ),
        (
            "fixed 16",
            json!({"type": "fixed", "name": "f", "size": 16}),
            Value::Fixed(16, b"sixteen letters.".to_vec()),
        ),
        (
            "enum",
            json!({"type": "enum", "name": "e", "symbols": ["A"]}),
            Value::Enum(0, "A".into()),
        ),
        (
            "array",
            json!({"type": "array", "items": "int"}),
            Value::Array(vec![]),
        ),
        (
            "date",
            json!({"type": "int", "logicalType": "date"}),
            Value::Date(7),
        ),
        (
            "time-millis",
            json!({"type": "int", "logicalType": "time-millis"}),
            Value::TimeMillis(7),
        ),
        ("time-micros", long("time-micros"), Value::TimeMicros(7)),
        (
            "timestamp-millis",
            long("timestamp-millis"),
            Value::TimestampMillis(7),
        ),
        (
            "timestamp-micros",
            long("timestamp-micros"),
            Value::TimestampMicros(7),
        ),
        (
            "timestamp-nanos",
            long("timestamp-nanos"),
            Value::TimestampNanos(7),
        ),
        (
            "local-timestamp-micros",
            long("local-timestamp-micros"),
            Value::LocalTimestampMicros(7),
        ),
        (
            "uuid",
            json!({"type": "string", "logicalType": "uuid"}),
            Value::Uuid(uuid.parse().unwrap()),
        ),
        ("decimal 9,2", decimal(4, 9, 2), unscaled(4)),
        ("decimal 9,2 in 5", decimal(5, 9, 2), unscaled(5)),
        ("decimal 18,2", decimal(8, 18, 2), unscaled(8)),
        (
            "decimal 9,2 bytes",
            json!({"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}),
            unscaled(4),
        ),
        ("bare decimal", json!("bytes"), Value::Bytes(vec![1; 4])),
    ]
}

fn compare(bytes: &[u8]) -> Option<&'static str> {
    let old = oracle::read_manifest(bytes, None);
    match (old, read_manifest(bytes, None)) {
        (Ok(old), Ok(new)) if old == new => None,
        (Ok(_), Ok(_)) => Some("other value"),
        (Err(old), Err(new)) => {
            assert_eq!(old.kind(), new.kind());
            None
        }
        (Ok(_), Err(new)) => {
            assert_eq!(new.kind(), ErrorKind::DataInvalid);
            Some("stricter")
        }
        (Err(_), Ok(_)) => Some("looser"),
    }
}

fn differences(found: &mut BTreeSet<String>, target: &str, bytes: &[u8], path: &[&str]) {
    for (name, kind, value) in writer_types() {
        for nullable in [false, true] {
            if nullable && name == "null" {
                continue;
            }
            let (mut schema, mut values) = written_values(bytes);
            let mut record = &mut schema;
            for step in &path[..path.len() - 1] {
                record = &mut field(record, step)["type"];
            }
            let changed = field(record, path[path.len() - 1]);
            changed.as_object_mut().unwrap().remove("default");
            changed["type"] = if nullable {
                json!(["null", kind])
            } else {
                kind.clone()
            };
            let mut place = &mut values[0];
            for step in path {
                let Value::Record(fields) = place else {
                    panic!("no record at {step}");
                };
                place = fields
                    .iter_mut()
                    .find_map(|(name, value)| (name == step).then_some(value))
                    .unwrap();
            }
            *place = if nullable {
                Value::Union(1, Box::new(value.clone()))
            } else {
                value.clone()
            };
            if let Some(difference) = compare(&write_values(bytes, &schema, values)) {
                found.insert(format!("{target} from {name}: {difference}"));
            }
        }
    }
}

fn one_entry(metadata: &ManifestMetadata) -> ManifestEntry {
    let mut entry = super::generator::entry(&mut Random::new(3), metadata);
    entry.data_file.file_path = "path".to_string();
    entry
}

#[test]
fn the_two_routes_differ_only_on_these_partition_types() {
    let mut found = BTreeSet::new();
    for kind in super::generator::primitive_types() {
        let metadata = partitioned_by(std::slice::from_ref(&kind));
        let mut entry = one_entry(&metadata);
        entry.data_file.partition = Struct::from_iter([None]);
        let bytes = encode(&metadata, &[entry]).unwrap();
        differences(&mut found, &kind.to_string(), &bytes, &[
            "data_file",
            "partition",
            "c1",
        ]);
    }
    let found: Vec<&str> = found.iter().map(String::as_str).collect();
    assert_eq!(found, PARTITION_DIFFERENCES);
}

const PARTITION_DIFFERENCES: &[&str] = &[
    "binary from array: stricter",
    "float from double over float: stricter",
    "float from double: stricter",
    "int from long over int: stricter",
    "uuid from fixed 16: looser",
];

#[test]
fn the_two_routes_differ_only_on_these_field_types() {
    let metadata = partitioned_by(&[PrimitiveType::Int]);
    let bytes = encode(&metadata, &[one_entry(&metadata)]).unwrap();
    let mut found = BTreeSet::new();
    let paths: [&[&str]; 9] = [
        &["status"],
        &["snapshot_id"],
        &["data_file", "content"],
        &["data_file", "file_path"],
        &["data_file", "record_count"],
        &["data_file", "key_metadata"],
        &["data_file", "sort_order_id"],
        &["data_file", "referenced_data_file"],
        &["data_file", "split_offsets"],
    ];
    for path in paths {
        differences(&mut found, path[path.len() - 1], &bytes, path);
    }
    let found: Vec<&str> = found.iter().map(String::as_str).collect();
    assert_eq!(found, FIELD_DIFFERENCES);
}

const FIELD_DIFFERENCES: &[&str] = &[
    "key_metadata from array: stricter",
    "sort_order_id from long over int: stricter",
];

fn one_partition(kind: &PrimitiveType, partition: Literal) -> (ManifestMetadata, ManifestEntry) {
    let metadata = partitioned_by(std::slice::from_ref(kind));
    let mut entry = one_entry(&metadata);
    entry.data_file.partition = Struct::from_iter([Some(partition)]);
    (metadata, entry)
}

#[test]
fn a_uuid_partition_is_read_as_java_writes_it() {
    let uuid = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff_u128;
    let value = Literal::Primitive(PrimitiveLiteral::UInt128(uuid));
    let (metadata, entry) = one_partition(&PrimitiveType::Uuid, value);
    let bytes = encode(&metadata, std::slice::from_ref(&entry)).unwrap();
    let (mut schema, mut values) = written_values(&bytes);
    let partition = &mut field(&mut schema, "data_file")["type"];
    let column = &mut field(&mut field(partition, "partition")["type"], "c1")["type"];
    *column = json!(["null", {"type": "fixed", "name": "uuid_fixed", "size": 16}]);
    let Value::Record(entry_fields) = &mut values[0] else {
        panic!("an entry is a record");
    };
    let Value::Record(file_fields) = &mut entry_fields[4].1 else {
        panic!("a data file is a record");
    };
    let raw = Value::Fixed(16, uuid.to_be_bytes().to_vec());
    file_fields[3].1 = Value::Record(vec![("c1".into(), Value::Union(1, Box::new(raw)))]);
    let bytes = write_values(&bytes, &schema, values);
    let partition = &mut field(&mut schema, "data_file")["type"];
    let column = &mut field(&mut field(partition, "partition")["type"], "c1")["type"];
    column[1]["logicalType"] = json!("uuid");
    let bytes = with_header_value(&bytes, "avro.schema", schema.to_string().as_bytes());
    assert!(oracle::read_manifest(&bytes, None).is_err());
    let (_, entries) = read_manifest(&bytes, None).unwrap();
    assert_eq!(entries, [entry]);
}

#[test]
fn a_type_that_the_schema_names_a_second_time_is_read() {
    let kind = PrimitiveType::Fixed(4);
    let metadata = partitioned_by(&[kind.clone(), kind]);
    let bytes = encode(&metadata, &[]).unwrap();
    let schema = String::from_utf8(header_value(&bytes, "avro.schema")).unwrap();
    let definition = r#"{"type":"fixed","name":"fixed_4","size":4}"#;
    let second = schema.rfind(definition).unwrap();
    let mut referring = schema.clone();
    referring.replace_range(second..second + definition.len(), r#""fixed_4""#);
    let one = partitioned_by(&[PrimitiveType::Fixed(4)]);
    let partition = |byte: u8| Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![byte; 4])));
    let mut entry = one_entry(&one);
    entry.data_file.partition = Struct::from_iter([partition(1)]);
    let mut block = layout(&encode(&one, std::slice::from_ref(&entry)).unwrap()).blocks[0]
        .1
        .clone();
    let end = block
        .windows(5)
        .position(|bytes| bytes == [2, 1, 1, 1, 1])
        .unwrap()
        + 5;
    block.splice(end..end, [2, 9, 9, 9, 9]);
    let mut bytes = with_header_value(&bytes, "avro.schema", referring.as_bytes());
    let marker = layout(&bytes).marker;
    put_long(&mut bytes, 1);
    put_bytes(&mut bytes, &block);
    bytes.extend_from_slice(&marker);
    entry.data_file.partition = Struct::from_iter([partition(1), partition(9)]);
    assert!(oracle::read_manifest(&bytes, None).is_err());
    assert_eq!(read_manifest(&bytes, None).unwrap().1, [entry]);
}

#[test]
fn a_renamed_field_is_found_by_its_id() {
    let (metadata, entry) = one_partition(&PrimitiveType::Int, Literal::int(7));
    let bytes = encode(&metadata, std::slice::from_ref(&entry)).unwrap();
    let schema = String::from_utf8(header_value(&bytes, "avro.schema")).unwrap();
    let expected = read_manifest(&bytes, None).unwrap();
    let renamed = |from: &str, to: &str| {
        let schema = schema.replace(&format!(r#""name":"{from}""#), &format!(r#""name":"{to}""#));
        with_header_value(&bytes, "avro.schema", schema.as_bytes())
    };
    for name in [
        "status",
        "data_file",
        "file_path",
        "partition",
        "record_count",
    ] {
        let bytes = renamed(name, "other");
        assert!(oracle::read_manifest(&bytes, None).is_err(), "{name}");
        assert_eq!(read_manifest(&bytes, None).unwrap(), expected, "{name}");
    }
    let same_shape = renamed("c1", "other");
    assert!(oracle::read_manifest(&same_shape, None).is_err());
    assert_eq!(read_manifest(&same_shape, None).unwrap(), expected);
    let status = r#""name":"status","type":"int""#;
    let schema = String::from_utf8(header_value(&same_shape, "avro.schema"))
        .unwrap()
        .replace(status, &status.replace("int", "long"));
    let other_shape = with_header_value(&bytes, "avro.schema", schema.as_bytes());
    let old = oracle::read_manifest(&other_shape, None).unwrap().1;
    assert!(old[0].data_file.partition.is_null_at_index(0));
    assert_eq!(read_manifest(&other_shape, None).unwrap(), expected);
}

#[test]
fn partition_values_follow_the_spec_when_the_file_has_another_order() {
    let metadata = partitioned_by(&[PrimitiveType::Int, PrimitiveType::Int]);
    let mut entry = one_entry(&metadata);
    entry.data_file.partition = Struct::from_iter([Some(Literal::int(1)), Some(Literal::int(2))]);
    let bytes = encode(&metadata, std::slice::from_ref(&entry)).unwrap();
    let (mut schema, values) = written_values(&bytes);
    let partition = &mut field(&mut schema, "data_file")["type"];
    fields(&mut field(partition, "partition")["type"]).reverse();
    let random = &mut Random::new(1);
    let values = values
        .iter()
        .map(|value| fitted(random, Some(value), &schema))
        .collect();
    let bytes = write_values(&bytes, &schema, values);
    let old = oracle::read_manifest(&bytes, None).unwrap().1;
    let swapped = Struct::from_iter([Some(Literal::int(2)), Some(Literal::int(1))]);
    assert_eq!(old[0].data_file.partition, swapped);
    assert_eq!(read_manifest(&bytes, None).unwrap().1, [entry]);
}

#[test]
fn a_missing_required_field_fails_with_the_first_entry_only() {
    let (metadata, entry) = one_partition(&PrimitiveType::Int, Literal::int(7));
    for (entries, fails) in [(vec![entry], true), (Vec::new(), false)] {
        let bytes = encode(&metadata, &entries).unwrap();
        let (schema, _) = written_values(&bytes);
        for name in [
            "status",
            "data_file",
            "file_path",
            "partition",
            "record_count",
        ] {
            let mut schema = schema.clone();
            let top = matches!(name, "status" | "data_file");
            let record = if top {
                &mut schema
            } else {
                &mut field(&mut schema, "data_file")["type"]
            };
            field(record, name)["field-id"] = json!(77);
            field(record, name)["name"] = json!("other");
            let bytes = with_header_value(&bytes, "avro.schema", schema.to_string().as_bytes());
            assert_eq!(assert_same_read(&bytes, name).is_none(), fails, "{name}");
        }
    }
}

#[test]
fn a_default_of_the_wrong_type_does_not_matter_to_the_new_route() {
    let (metadata, entry) = one_partition(&PrimitiveType::Int, Literal::int(7));
    let bytes = encode(&metadata, std::slice::from_ref(&entry)).unwrap();
    let schema = String::from_utf8(header_value(&bytes, "avro.schema")).unwrap();
    let broken = schema.replace(
        r#""type":"int","default":0"#,
        r#""type":"int","default":"zero""#,
    );
    assert_ne!(schema, broken);
    let broken = with_header_value(&bytes, "avro.schema", broken.as_bytes());
    assert!(oracle::read_manifest(&broken, None).is_err());
    assert_eq!(
        read_manifest(&broken, None).unwrap(),
        read_manifest(&bytes, None).unwrap()
    );
}

#[test]
fn a_broken_table_schema_needs_the_fallback_in_both() {
    let random = &mut Random::new(23);
    let metadata = metadata(random, FormatVersion::V2);
    let entries: Vec<_> = (0..3)
        .map(|_| super::generator::entry(random, &metadata))
        .collect();
    let bytes = encode(&metadata, &entries).unwrap();
    let broken = with_header_value(
        &bytes,
        "schema",
        br#"{"type":"record","name":"manifest_entry"}"#,
    );
    assert!(assert_same_read(&broken, "a broken table schema").is_none());
    for _ in 0..2 {
        let fallback = Some(metadata.schema.clone());
        let old = oracle::read_manifest(&broken, fallback.clone()).unwrap();
        let new = read_manifest(&broken, fallback).unwrap();
        assert_eq!(old, new);
        assert_eq!(new.1.len(), 3);
        assert!(read_manifest(&broken, None).is_err());
    }
}
