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

mod damage;
mod files;
pub(crate) mod generator;
mod schemas;
mod writes;

use std::path::{Path, PathBuf};

use repark_avro::decode::Decoder;
use repark_iceberg_error::{ErrorKind, Result};

use super::codec::{ManifestEncoder, read_manifest};
use super::{ManifestEntry, ManifestMetadata, oracle};

pub(crate) fn cases(default: u64) -> std::ops::Range<u64> {
    let scale = std::env::var("MANIFEST_DIFFERENTIAL_SCALE")
        .ok()
        .and_then(|scale| scale.parse().ok())
        .unwrap_or(1);
    0..default * scale
}

pub(crate) struct Layout {
    pub(crate) header: Vec<(Vec<u8>, Vec<u8>)>,
    pub(crate) marker: [u8; 16],
    pub(crate) blocks: Vec<(i64, Vec<u8>)>,
}

pub(crate) fn layout(bytes: &[u8]) -> Layout {
    let mut decoder = Decoder::new(bytes);
    assert_eq!(decoder.fixed(4).unwrap(), b"Obj\x01");
    let mut header = Vec::new();
    loop {
        let count = decoder.item_count().unwrap();
        if count == 0 {
            break;
        }
        for _ in 0..count {
            let key = decoder.bytes().unwrap().to_vec();
            header.push((key, decoder.bytes().unwrap().to_vec()));
        }
    }
    let marker = decoder.array().unwrap();
    let mut blocks = Vec::new();
    while !decoder.is_empty() {
        let count = decoder.long().unwrap();
        blocks.push((count, decoder.bytes().unwrap().to_vec()));
        assert_eq!(decoder.array::<16>().unwrap(), marker);
    }
    Layout {
        header,
        marker,
        blocks,
    }
}

pub(crate) fn assert_same_file(old: &[u8], new: &[u8], context: &str) {
    assert_eq!(old.len(), new.len(), "length of {context}");
    let (mut old, mut new) = (layout(old), layout(new));
    old.header.sort();
    new.header.sort();
    for (old, new) in old.header.iter().zip(&new.header) {
        assert_eq!(
            String::from_utf8_lossy(&old.0),
            String::from_utf8_lossy(&new.0),
            "header key of {context}"
        );
        assert_eq!(
            String::from_utf8_lossy(&old.1),
            String::from_utf8_lossy(&new.1),
            "header value of {context}"
        );
    }
    assert_eq!(old.header.len(), new.header.len(), "header of {context}");
    assert!(old.blocks == new.blocks, "blocks of {context}");
}

pub(crate) fn assert_same_result<T: PartialEq + std::fmt::Debug>(
    old: Result<T>,
    new: Result<T>,
    context: &str,
) -> Option<T> {
    match (old, new) {
        (Ok(old), Ok(new)) => {
            assert!(old == new, "{context}\nold: {old:?}\nnew: {new:?}");
            Some(new)
        }
        (Err(old), Err(new)) => {
            assert_eq!(old.kind(), new.kind(), "{context}\nold: {old}\nnew: {new}");
            None
        }
        (Ok(_), Err(new)) => panic!("{context}: only the new route fails: {new}"),
        (Err(old), Ok(_)) => panic!("{context}: only the old route fails: {old}"),
    }
}

fn encode(metadata: &ManifestMetadata, entries: &[ManifestEntry]) -> Result<Vec<u8>> {
    let partition_type = metadata.partition_spec.partition_type(&metadata.schema)?;
    let mut encoder = ManifestEncoder::new(metadata, &partition_type)?;
    for entry in entries {
        encoder.append(entry)?;
    }
    Ok(encoder.finish())
}

fn assert_same_read(bytes: &[u8], context: &str) -> Option<(ManifestMetadata, Vec<ManifestEntry>)> {
    let old = oracle::read_manifest(bytes, None);
    let fresh = read_manifest(bytes, None);
    let planned = read_manifest(bytes, None);
    let new = assert_same_result(fresh, planned, context);
    match (old, new) {
        (Ok(old), Some(new)) => {
            assert!(old == new, "{context}\nold: {old:?}\nnew: {new:?}");
            Some(new)
        }
        (Err(old), None) => {
            assert_eq!(old.kind(), ErrorKind::DataInvalid, "{context}: {old}");
            None
        }
        (Ok(_), None) => panic!("{context}: only the new route fails"),
        (Err(old), Some(_)) => panic!("{context}: only the old route fails: {old}"),
    }
}

pub(crate) fn avro_files(directory: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut open = vec![directory.to_path_buf()];
    while let Some(directory) = open.pop() {
        for item in std::fs::read_dir(directory).unwrap() {
            let path = item.unwrap().path();
            if path.is_dir() {
                open.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "avro")
            {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}
