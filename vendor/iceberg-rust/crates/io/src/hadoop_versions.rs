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

use repark_iceberg_error::Result;

use crate::FileIO;

pub const HINT_WALK_LIMIT: u64 = 10_000;

pub const HADOOP_METADATA_SUFFIXES: [&str; 3] =
    [".metadata.json", ".gz.metadata.json", ".metadata.json.gz"];

pub const VERSION_HINT: &str = "version-hint.text";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableVersion {
    pub version: i32,
    pub location: String,
}

#[must_use]
pub fn hadoop_metadata_names(version: i32) -> [String; 3] {
    HADOOP_METADATA_SUFFIXES.map(|suffix| format!("v{version}{suffix}"))
}

#[must_use]
pub fn java_hint_version(raw: &[u8]) -> Option<i32> {
    String::from_utf8_lossy(raw)
        .split(['\n', '\r'])
        .next()
        .and_then(|line| line.parse::<i32>().ok())
}

#[must_use]
pub fn hadoop_listing_stem(name: &str) -> Option<i32> {
    let (stem, _) = name.strip_prefix('v')?.split_once('.')?;
    stem.parse().ok()
}

#[must_use]
pub fn newest_listed_version<'names>(
    names: impl IntoIterator<Item = &'names str>,
) -> Option<(i32, String)> {
    let names: HashSet<&str> = names.into_iter().collect();
    names
        .iter()
        .filter_map(|name| hadoop_listing_stem(name))
        .filter(|version| *version >= 0)
        .filter_map(|version| {
            hadoop_metadata_names(version)
                .into_iter()
                .find(|name| names.contains(name.as_str()))
                .map(|name| (version, name))
        })
        .max_by_key(|(version, _)| *version)
}

pub async fn read_version_hint(file_io: &FileIO, metadata_dir: &str) -> Option<i32> {
    let input = file_io
        .new_input(format!("{metadata_dir}/{VERSION_HINT}"))
        .ok()?;
    java_hint_version(&input.read().await.ok()?)
}

#[allow(clippy::missing_errors_doc)]
pub async fn hadoop_metadata_file(
    file_io: &FileIO,
    metadata_dir: &str,
    version: i32,
) -> Result<Option<String>> {
    for name in hadoop_metadata_names(version) {
        let candidate = format!("{metadata_dir}/{name}");
        if file_io.exists(&candidate).await? {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

#[allow(clippy::missing_errors_doc)]
pub async fn newest_version_after(
    file_io: &FileIO,
    metadata_dir: &str,
    found: TableVersion,
) -> Result<Option<TableVersion>> {
    let mut newest = found;
    for _ in 0..=HINT_WALK_LIMIT {
        let Some(version) = newest.version.checked_add(1) else {
            return Ok(Some(newest));
        };
        let Some(location) = hadoop_metadata_file(file_io, metadata_dir, version).await? else {
            return Ok(Some(newest));
        };
        newest = TableVersion { version, location };
    }
    Ok(None)
}
