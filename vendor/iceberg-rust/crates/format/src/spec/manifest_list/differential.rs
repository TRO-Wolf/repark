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
use apache_avro::{Codec, Schema as AvroSchema, Writer};
use repark_avro::container::ContainerWriter;
use repark_iceberg_error::{ErrorKind, Result};
use repark_iceberg_io::FileIO;
use serde_json::{Value as Json, json};

use super::codec::{put_manifest, read_list, schema_text};
use super::{ManifestFile, ManifestListWriter, oracle};
use crate::spec::FormatVersion;
use crate::spec::manifest::differential::generator::{Random, manifest_file};
use crate::spec::manifest::differential::{assert_same_file, assert_same_result, cases, layout};

const VERSIONS: [FormatVersion; 3] = [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3];

fn encode(manifests: &[ManifestFile], version: FormatVersion) -> Result<Vec<u8>> {
    let mut writer = ContainerWriter::new(&schema_text(version), &[("snapshot-id", b"7")]);
    for manifest in manifests {
        writer.append(|out| put_manifest(out, manifest, version))?;
    }
    Ok(writer.finish())
}

fn encode_as_before(
    manifests: &[ManifestFile],
    version: FormatVersion,
    codec: Codec,
) -> Result<Vec<u8>> {
    let metadata = [("snapshot-id".to_string(), "7".to_string())];
    oracle::write_list(metadata, manifests.to_vec(), version, codec)
}

#[test]
fn both_routes_write_the_same_lists_and_read_each_other() {
    let (mut lists, mut entries) = (0, 0);
    for version in VERSIONS {
        for seed in cases(150) {
            let random = &mut Random::new(seed << 2 | version as u64);
            let count = if random.one_in(20) {
                300
            } else {
                random.below(6)
            };
            let manifests: Vec<_> = (0..count).map(|_| manifest_file(random, version)).collect();
            let context = format!("manifest list of version {}, seed {seed}", version as u8);
            let old = encode_as_before(&manifests, version, Codec::Null).unwrap();
            let new = encode(&manifests, version).unwrap();
            assert_same_file(&old, &new, &context);
            let codec = Codec::Deflate(Default::default());
            let packed = encode_as_before(&manifests, version, codec).unwrap();
            for bytes in [&old, &new, &packed] {
                for reader in VERSIONS {
                    let context = format!("{context}, read as version {}", reader as u8);
                    let list = assert_same_result(
                        oracle::read_list(bytes, reader),
                        read_list(bytes, reader),
                        &context,
                    );
                    if reader == version {
                        assert_eq!(list.unwrap().entries.len(), count, "{context}");
                    }
                }
            }
            lists += 1;
            entries += count;
        }
    }
    println!("{lists} manifest lists with {entries} entries equal");
}

#[test]
fn counts_that_do_not_fit_or_are_missing_are_refused_by_both() {
    let random = &mut Random::new(9);
    let changes: [fn(&mut ManifestFile); 6] = [
        |file| file.added_files_count = Some(u32::MAX),
        |file| file.existing_rows_count = Some(u64::MAX),
        |file| file.first_row_id = Some(u64::MAX),
        |file| file.added_files_count = None,
        |file| file.deleted_rows_count = None,
        |file| file.key_metadata = Some(Vec::new()),
    ];
    for version in VERSIONS {
        for (position, change) in changes.iter().enumerate() {
            let mut file = manifest_file(random, version);
            change(&mut file);
            let context = format!("change {position} in version {}", version as u8);
            let files = [file];
            let old = encode_as_before(&files, version, Codec::Null);
            match (old, encode(&files, version)) {
                (Ok(old), Ok(new)) => assert_same_file(&old, &new, &context),
                (Err(old), Err(new)) => assert_eq!(old.kind(), new.kind(), "{context}"),
                (old, new) => panic!("{context}: old {:?}, new {:?}", old.err(), new.err()),
            }
        }
    }
}

#[tokio::test]
async fn the_public_writer_writes_what_the_old_one_wrote() {
    let random = &mut Random::new(31);
    let io = FileIO::new_with_memory();
    for version in VERSIONS {
        for parent in [None, Some(-5)] {
            let path = format!("memory://lists/{}-{}.avro", version as u8, parent.is_some());
            let output = io.new_output(&path).unwrap();
            let null = |value: Option<i64>| value.map_or("null".to_string(), |v| v.to_string());
            let pair = |key: &str, value: String| (key.to_string(), value);
            let mut metadata = vec![
                pair("snapshot-id", "77".to_string()),
                pair("format-version", (version as u8).to_string()),
            ];
            let mut writer = match version {
                FormatVersion::V1 => ManifestListWriter::v1(output, 77, parent),
                FormatVersion::V2 => ManifestListWriter::v2(output, 77, parent, 9),
                FormatVersion::V3 => ManifestListWriter::v3(output, 77, parent, 9, Some(400)),
            };
            if version == FormatVersion::V1 {
                metadata.extend(parent.map(|id| pair("parent-snapshot-id", id.to_string())));
            } else {
                metadata.push(pair("parent-snapshot-id", null(parent)));
                metadata.push(pair("sequence-number", "9".to_string()));
            }
            if version == FormatVersion::V3 {
                metadata.push(pair("first-row-id", "400".to_string()));
            }
            let manifests: Vec<_> = (0..4)
                .map(|_| ManifestFile {
                    sequence_number: 3,
                    min_sequence_number: -1,
                    added_snapshot_id: 77,
                    added_rows_count: Some(random.below(100) as u64),
                    existing_rows_count: Some(random.below(100) as u64),
                    ..manifest_file(random, version)
                })
                .collect();
            writer.add_manifests(manifests.into_iter()).unwrap();
            writer.close().await.unwrap();
            let new = io.new_input(&path).unwrap().read().await.unwrap();
            let written = read_list(&new, version).unwrap().entries;
            assert_eq!(written.len(), 4);
            let old = oracle::write_list(metadata, written, version, Codec::Null).unwrap();
            assert_same_file(&old, &new, &path);
        }
    }
}

fn with_schema(version: FormatVersion, change: impl Fn(&mut Json, &mut Value)) -> Vec<u8> {
    let file = manifest_file(&mut Random::new(4), version);
    let file = ManifestFile {
        added_files_count: Some(1),
        ..file
    };
    let bytes = encode(&[file], version).unwrap();
    let mut value = apache_avro::Reader::new(&bytes[..])
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut schema = serde_json::from_str(&schema_text(version)).unwrap();
    change(&mut schema, &mut value);
    let schema = AvroSchema::parse(&schema).unwrap();
    let mut writer = Writer::new(&schema, Vec::new());
    writer.append(value).unwrap();
    writer.into_inner().unwrap()
}

fn position(schema: &Json, name: &str) -> usize {
    let fields = schema["fields"].as_array().unwrap();
    fields
        .iter()
        .position(|field| field["name"] == name)
        .unwrap()
}

fn values(value: &mut Value) -> &mut Vec<(String, Value)> {
    match value {
        Value::Record(values) => values,
        other => panic!("not a record: {other:?}"),
    }
}

#[test]
fn the_two_routes_differ_only_on_these_list_fields() {
    let long = |value| Value::Long(value);
    let kinds: Vec<(&str, Json, Value)> = vec![
        ("int", json!("int"), Value::Int(1)),
        ("long", json!("long"), long(1)),
        ("negative", json!("long"), long(-1)),
        ("long over int", json!("long"), long(1 << 40)),
        ("string", json!("string"), Value::String("text".into())),
        ("bytes", json!("bytes"), Value::Bytes(b"byte".to_vec())),
        ("double", json!("double"), Value::Double(1.0)),
        ("boolean", json!("boolean"), Value::Boolean(true)),
        (
            "nullable long",
            json!(["null", "long"]),
            Value::Union(1, Box::new(long(1))),
        ),
        (
            "long or null",
            json!(["long", "null"]),
            Value::Union(0, Box::new(long(1))),
        ),
        (
            "a null",
            json!(["null", "long"]),
            Value::Union(0, Box::new(Value::Null)),
        ),
    ];
    let mut found = BTreeSet::new();
    for version in VERSIONS {
        for name in [
            "manifest_path",
            "partition_spec_id",
            "added_snapshot_id",
            "added_rows_count",
            "key_metadata",
            "first_row_id",
            "content",
        ] {
            let schema = serde_json::from_str::<Json>(&schema_text(version)).unwrap();
            let fields = schema["fields"].as_array().unwrap();
            if !fields.iter().any(|field| field["name"] == name) {
                continue;
            }
            for (kind_name, kind, value) in &kinds {
                let bytes = with_schema(version, |schema, entry| {
                    let at = position(schema, name);
                    schema["fields"][at] = json!({"name": name, "type": kind});
                    values(entry)[at].1 = value.clone();
                });
                let old = oracle::read_list(&bytes, version);
                let difference = match (old, read_list(&bytes, version)) {
                    (Ok(old), Ok(new)) if old == new => continue,
                    (Ok(_), Ok(_)) => "other value",
                    (Err(old), Err(new)) => {
                        assert_eq!(old.kind(), new.kind());
                        continue;
                    }
                    (Ok(_), Err(_)) => "stricter",
                    (Err(_), Ok(_)) => "looser",
                };
                let version = version as u8;
                found.insert(format!(
                    "{name} of version {version} from {kind_name}: {difference}"
                ));
            }
        }
    }
    let found: Vec<&str> = found.iter().map(String::as_str).collect();
    assert_eq!(found, DIFFERENCES);
}

const DIFFERENCES: &[&str] = &[
    "first_row_id of version 3 from int: looser",
    "first_row_id of version 3 from long over int: looser",
    "first_row_id of version 3 from long: looser",
    "key_metadata of version 2 from bytes: looser",
    "key_metadata of version 2 from string: looser",
    "key_metadata of version 3 from bytes: looser",
    "key_metadata of version 3 from string: looser",
    "partition_spec_id of version 1 from long over int: stricter",
];

#[test]
fn a_missing_field_is_defaulted_or_refused_alike() {
    for version in VERSIONS {
        let schema = serde_json::from_str::<Json>(&schema_text(version)).unwrap();
        for field in schema["fields"].as_array().unwrap() {
            let name = field["name"].as_str().unwrap();
            let bytes = with_schema(version, |schema, entry| {
                let at = position(schema, name);
                schema["fields"].as_array_mut().unwrap().remove(at);
                values(entry).remove(at);
            });
            for reader in VERSIONS {
                assert_same_result(
                    oracle::read_list(&bytes, reader),
                    read_list(&bytes, reader),
                    &format!("no {name} in version {}", version as u8),
                );
            }
        }
    }
}

#[test]
fn version_1_counts_under_their_new_names_stay_unread() {
    let bytes = with_schema(FormatVersion::V1, |schema, entry| {
        let at = position(schema, "added_data_files_count");
        schema["fields"][at]["name"] = json!("added_files_count");
        values(entry)[at].0 = "added_files_count".to_string();
        schema["fields"][0]["doc"] = json!("another writer");
        schema["fields"][1]["type"] = json!(["null", "long"]);
        let length = values(entry)[1].1.clone();
        values(entry)[1].1 = Value::Union(1, Box::new(length));
    });
    let old = oracle::read_list(&bytes, FormatVersion::V1).unwrap();
    let new = read_list(&bytes, FormatVersion::V1).unwrap();
    assert_eq!(old, new);
    assert_eq!(new.entries[0].added_files_count, None);
    let as_v2 = read_list(&bytes, FormatVersion::V2);
    assert_same_result(
        oracle::read_list(&bytes, FormatVersion::V2),
        as_v2,
        "as version 2",
    );
}

#[test]
fn damaged_lists_are_refused_or_read_as_before() {
    let random = &mut Random::new(6);
    let samples: Vec<Vec<u8>> = VERSIONS
        .iter()
        .flat_map(|version| {
            let files: Vec<_> = (0..40).map(|_| manifest_file(random, *version)).collect();
            let packed = Codec::Deflate(Default::default());
            [
                encode(&files, *version).unwrap(),
                encode_as_before(&files, *version, packed).unwrap(),
            ]
        })
        .collect();
    let (mut equal, mut refused) = (0, 0);
    for (position, sample) in samples.iter().enumerate() {
        let version = VERSIONS[position / 2];
        let blocks: usize = layout(sample)
            .blocks
            .iter()
            .map(|(_, block)| block.len())
            .sum();
        let whole = read_list(sample, version).unwrap();
        for cut in (0..sample.len()).step_by(7) {
            let error = match read_list(&sample[..cut], version) {
                Err(error) => error,
                Ok(list) => {
                    assert!(list.entries.len() < whole.entries.len());
                    continue;
                }
            };
            assert_eq!(error.kind(), ErrorKind::DataInvalid, "cut at {cut}");
        }
        for seed in cases(400) {
            let random = &mut Random::new(seed);
            let mut bytes = sample.clone();
            let at = bytes.len() - 1 - random.below(blocks);
            bytes[at] ^= 1 << random.below(8);
            match read_list(&bytes, version) {
                Err(error) => {
                    assert_eq!(error.kind(), ErrorKind::DataInvalid, "seed {seed}");
                    refused += 1;
                }
                Ok(new) => {
                    assert_eq!(
                        oracle::read_list(&bytes, version).unwrap(),
                        new,
                        "seed {seed}"
                    );
                    equal += 1;
                }
            }
        }
    }
    println!("changed lists: {refused} refused, {equal} read alike");
}
