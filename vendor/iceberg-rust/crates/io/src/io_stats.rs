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

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IcebergIoOp {
    Exists,
    Metadata,
    Read,
    RangedRead,
    FooterRead,
    Write,
    Delete,
    List,
}

impl IcebergIoOp {
    pub const ALL: [Self; 8] = [
        Self::Exists,
        Self::Metadata,
        Self::Read,
        Self::RangedRead,
        Self::FooterRead,
        Self::Write,
        Self::Delete,
        Self::List,
    ];

    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Exists => "exists",
            Self::Metadata => "metadata",
            Self::Read => "read",
            Self::RangedRead => "ranged_read",
            Self::FooterRead => "footer_read",
            Self::Write => "write",
            Self::Delete => "delete",
            Self::List => "list",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Exists => 0,
            Self::Metadata => 1,
            Self::Read => 2,
            Self::RangedRead => 3,
            Self::FooterRead => 4,
            Self::Write => 5,
            Self::Delete => 6,
            Self::List => 7,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IcebergFileClass {
    TableMetadata,
    ManifestList,
    Manifest,
    DataFile,
    DeleteFile,
    Other,
}

impl IcebergFileClass {
    pub const ALL: [Self; 6] = [
        Self::TableMetadata,
        Self::ManifestList,
        Self::Manifest,
        Self::DataFile,
        Self::DeleteFile,
        Self::Other,
    ];

    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::TableMetadata => "table_metadata",
            Self::ManifestList => "manifest_list",
            Self::Manifest => "manifest",
            Self::DataFile => "data_file",
            Self::DeleteFile => "delete_file",
            Self::Other => "other",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::TableMetadata => 0,
            Self::ManifestList => 1,
            Self::Manifest => 2,
            Self::DataFile => 3,
            Self::DeleteFile => 4,
            Self::Other => 5,
        }
    }
}

#[must_use]
pub fn classify_iceberg_path(path: &str) -> IcebergFileClass {
    let trimmed = path.trim_end_matches('/');
    let (parent, name) = trimmed.rsplit_once('/').unwrap_or(("", trimmed));
    let name = name.to_ascii_lowercase();
    let in_metadata_dir = parent.rsplit('/').next() == Some("metadata");
    if name.ends_with(".metadata.json") || name.ends_with(".metadata.json.gz") {
        return IcebergFileClass::TableMetadata;
    }
    let names_deletes = name.starts_with("pos-del")
        || name.starts_with("eq-del")
        || name.starts_with("dv-")
        || name.contains("-deletes");
    let extension = name.rsplit_once('.').map_or("", |(_, extension)| extension);
    match extension {
        "avro" if in_metadata_dir => {
            if name.starts_with("snap-") {
                IcebergFileClass::ManifestList
            } else {
                IcebergFileClass::Manifest
            }
        }
        "puffin" if names_deletes || !in_metadata_dir => IcebergFileClass::DeleteFile,
        "parquet" | "orc" | "avro" if names_deletes => IcebergFileClass::DeleteFile,
        "parquet" | "orc" | "avro" => IcebergFileClass::DataFile,
        _ => IcebergFileClass::Other,
    }
}

pub const PARQUET_TAIL_MAGIC: &[u8; 4] = b"PAR1";

pub const PUFFIN_TAIL_MAGIC: &[u8; 4] = b"PFA1";

#[must_use]
pub fn ranged_read_op(class: IcebergFileClass, returned: &[u8]) -> IcebergIoOp {
    let splits = matches!(
        class,
        IcebergFileClass::DataFile | IcebergFileClass::DeleteFile
    );
    if splits && (returned.ends_with(PARQUET_TAIL_MAGIC) || returned.ends_with(PUFFIN_TAIL_MAGIC)) {
        IcebergIoOp::FooterRead
    } else {
        IcebergIoOp::RangedRead
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IcebergIoCount {
    pub requests: u64,
    pub bytes: u64,
}

impl IcebergIoCount {
    fn add(self, other: Self) -> Self {
        Self {
            requests: self.requests.saturating_add(other.requests),
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }
}

const OPS: usize = IcebergIoOp::ALL.len();
const CLASSES: usize = IcebergFileClass::ALL.len();

#[derive(Debug, Default)]
#[repr(align(64))]
struct IoCell {
    requests: AtomicU64,
    bytes: AtomicU64,
}

#[derive(Debug, Default)]
pub struct IcebergIoCounters {
    cells: [[IoCell; CLASSES]; OPS],
}

impl IcebergIoCounters {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&self, op: IcebergIoOp, class: IcebergFileClass, requests: u64, bytes: u64) {
        let cell = &self.cells[op.index()][class.index()];
        if requests > 0 {
            cell.requests.fetch_add(requests, Ordering::Relaxed);
        }
        if bytes > 0 {
            cell.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn record_path(&self, op: IcebergIoOp, path: &str, requests: u64, bytes: u64) {
        self.record(op, classify_iceberg_path(path), requests, bytes);
    }

    #[must_use]
    pub fn snapshot(&self) -> IcebergIoStats {
        let mut cells = [[IcebergIoCount::default(); CLASSES]; OPS];
        for (row, counters) in cells.iter_mut().zip(self.cells.iter()) {
            for (count, cell) in row.iter_mut().zip(counters.iter()) {
                *count = IcebergIoCount {
                    requests: cell.requests.load(Ordering::Relaxed),
                    bytes: cell.bytes.load(Ordering::Relaxed),
                };
            }
        }
        IcebergIoStats { cells }
    }

    pub fn reset(&self) {
        for cell in self.cells.iter().flatten() {
            cell.requests.store(0, Ordering::Relaxed);
            cell.bytes.store(0, Ordering::Relaxed);
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IcebergIoStats {
    cells: [[IcebergIoCount; CLASSES]; OPS],
}

impl IcebergIoStats {
    #[must_use]
    pub fn get(&self, op: IcebergIoOp, class: IcebergFileClass) -> IcebergIoCount {
        self.cells[op.index()][class.index()]
    }

    #[must_use]
    pub fn by_op(&self, op: IcebergIoOp) -> IcebergIoCount {
        self.cells[op.index()]
            .iter()
            .fold(IcebergIoCount::default(), |sum, count| sum.add(*count))
    }

    #[must_use]
    pub fn by_class(&self, class: IcebergFileClass) -> IcebergIoCount {
        self.cells
            .iter()
            .fold(IcebergIoCount::default(), |sum, row| {
                sum.add(row[class.index()])
            })
    }

    #[must_use]
    pub fn total(&self) -> IcebergIoCount {
        self.cells
            .iter()
            .flatten()
            .fold(IcebergIoCount::default(), |sum, count| sum.add(*count))
    }
}

#[cfg(test)]
#[path = "io_stats_tests.rs"]
mod tests;
