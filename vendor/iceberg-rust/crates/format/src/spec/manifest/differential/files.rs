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

use std::path::Path;

use super::{assert_same_read, assert_same_result, avro_files, layout};
use crate::spec::manifest_list::{ManifestList, oracle as list_oracle};
use crate::spec::{FormatVersion, Manifest};

fn holds_a_manifest_list(bytes: &[u8]) -> bool {
    layout(bytes).header.iter().any(|(key, value)| {
        let schema: serde_json::Value = match key.as_slice() {
            b"avro.schema" => serde_json::from_slice(value).unwrap(),
            _ => return false,
        };
        schema["name"] == "manifest_file"
    })
}

#[test]
fn both_routes_read_every_fixture_alike() {
    let testdata = Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata");
    let (mut manifests, mut lists, mut entries) = (0, 0, 0);
    for path in avro_files(&testdata) {
        let bytes = std::fs::read(&path).unwrap();
        let context = path.display().to_string();
        if holds_a_manifest_list(&bytes) {
            for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
                let old = list_oracle::read_list(&bytes, version);
                let new = ManifestList::parse_with_version(&bytes, version);
                let list = assert_same_result(old, new, &context);
                entries += list.map_or(0, |list| list.entries().len());
            }
            lists += 1;
        } else {
            let (metadata, read) = assert_same_read(&bytes, &context).unwrap();
            entries += read.len();
            manifests += 1;
            let whole = Manifest::parse_avro(&bytes).unwrap();
            assert_eq!(whole, Manifest::new(metadata, read), "{context}");
        }
    }
    println!("{manifests} manifests and {lists} manifest lists equal, {entries} entries");
    assert!(manifests >= 33 && lists >= 13, "{manifests} {lists}");
}
