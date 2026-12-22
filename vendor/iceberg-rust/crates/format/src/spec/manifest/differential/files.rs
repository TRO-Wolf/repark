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

use std::path::{Path, PathBuf};

use super::{assert_same_read, assert_same_result, avro_files, layout};
use crate::spec::manifest::oracle;
use crate::spec::manifest_list::{ManifestList, oracle as list_oracle};
use crate::spec::{FormatVersion, Literal, Manifest, PrimitiveLiteral, Struct};

fn root_name(bytes: &[u8]) -> String {
    let schema = layout(bytes)
        .header
        .into_iter()
        .find_map(|(key, value)| (key == b"avro.schema").then_some(value))
        .unwrap();
    let schema: serde_json::Value = serde_json::from_slice(&schema).unwrap();
    schema["name"].as_str().unwrap_or_default().to_string()
}

#[derive(Default)]
struct Compared {
    manifests: usize,
    lists: usize,
    entries: usize,
    only_new: Vec<String>,
}

fn compare_files(directory: &Path) -> Compared {
    let mut compared = Compared::default();
    for path in avro_files(directory) {
        let bytes = std::fs::read(&path).unwrap();
        let context = path.display().to_string();
        match root_name(&bytes).as_str() {
            "manifest_file" => {
                for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
                    let old = list_oracle::read_list(&bytes, version);
                    let new = ManifestList::parse_with_version(&bytes, version);
                    let list = assert_same_result(old, new, &context);
                    compared.entries += list.map_or(0, |list| list.entries().len());
                }
                compared.lists += 1;
            }
            "manifest_entry" => {
                let whole = Manifest::parse_avro(&bytes)
                    .unwrap_or_else(|error| panic!("{context}: {error}"));
                compared.entries += whole.entries().len();
                compared.manifests += 1;
                if oracle::read_manifest(&bytes, None).is_err() {
                    compared.only_new.push(context);
                    continue;
                }
                let (metadata, read) = assert_same_read(&bytes, &context).unwrap();
                assert_eq!(whole, Manifest::new(metadata, read), "{context}");
            }
            _ => {}
        }
    }
    println!(
        "{} manifests and {} manifest lists with {} entries, {} read by the new route only",
        compared.manifests,
        compared.lists,
        compared.entries,
        compared.only_new.len()
    );
    compared
}

#[test]
fn both_routes_read_every_fixture_alike() {
    let compared = compare_files(&testdata());
    assert!(compared.manifests >= 33 + 21 && compared.lists >= 13 + 10);
    let only_new: Vec<&str> = compared
        .only_new
        .iter()
        .map(|path| path.rsplit_once("manifest_codec/").unwrap().1)
        .collect();
    assert_eq!(only_new, ONLY_NEW);
}

const ONLY_NEW: &[&str] = &[
    "iceberg_java_1_11_0/v1/manifest-0.avro",
    "iceberg_java_1_11_0/v2/manifest-0.avro",
    "iceberg_java_1_11_0/v3/manifest-0.avro",
    "spark_4_1_2/v2_kinds/manifest-0.avro",
    "spark_4_1_2/v2_kinds/manifest-1.avro",
];

fn testdata() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata")
}

#[test]
fn iceberg_java_partitions_of_a_uuid_and_of_repeated_types_are_read() {
    let uuid = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff_u128;
    let values = [
        Some(PrimitiveLiteral::UInt128(uuid)),
        None,
        None,
        Some(PrimitiveLiteral::Int128(-1_250)),
        Some(PrimitiveLiteral::Int128(99_999_999)),
        Some(PrimitiveLiteral::Binary(b"xy".to_vec())),
        Some(PrimitiveLiteral::Float(1.5.into())),
        Some(PrimitiveLiteral::Double((-0.0).into())),
    ];
    let first = Struct::from_iter(values.map(|value| value.map(Literal::Primitive)));
    let second = Struct::from_iter([const { None }; 8]);
    for version in 1..=3 {
        let path = format!("manifest_codec/iceberg_java_1_11_0/v{version}/manifest-0.avro");
        let bytes = std::fs::read(testdata().join(path)).unwrap();
        let manifest = Manifest::parse_avro(&bytes).unwrap();
        let partitions: Vec<&Struct> = manifest
            .entries()
            .iter()
            .map(|entry| entry.data_file().partition())
            .collect();
        assert_eq!(partitions, [&first, &second], "version {version}");
    }
}

#[test]
#[ignore = "compares the files under the directories that MANIFEST_DIFFERENTIAL_DIRS names"]
fn both_routes_read_given_directories_alike() {
    let directories = std::env::var("MANIFEST_DIFFERENTIAL_DIRS").unwrap();
    for directory in directories.split(':') {
        println!("{directory}");
        for path in compare_files(Path::new(directory)).only_new {
            println!("new route only: {path}");
        }
    }
}
