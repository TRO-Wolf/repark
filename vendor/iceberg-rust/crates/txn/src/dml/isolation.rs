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

use repark_iceberg_format::spec::FormatVersion;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::dml::DmlError;

pub const WRITE_DELETE_MODE: &str = "write.delete.mode";
pub const WRITE_UPDATE_MODE: &str = "write.update.mode";
const MODE_MERGE_ON_READ: &str = "merge-on-read";

/// The resolved row-level write strategy for a `DELETE` or `UPDATE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// Write position-delete files (+ for UPDATE, new data files) + commit a `RowDelta`.
    MergeOnRead,
    /// Rewrite affected data files + commit an `OverwriteFiles`.
    CopyOnWrite,
}

impl WriteMode {
    /// Resolves the mode from a table property. Iceberg defaults to copy-on-write.
    pub fn from_property(table: &Table, property: &str) -> Self {
        match table
            .metadata()
            .properties()
            .get(property)
            .map(String::as_str)
        {
            Some(MODE_MERGE_ON_READ) => WriteMode::MergeOnRead,
            _ => WriteMode::CopyOnWrite,
        }
    }
}

/// The Iceberg row-level isolation-level table properties. Both default to `"serializable"`.
pub const WRITE_DELETE_ISOLATION_LEVEL: &str = "write.delete.isolation-level";
pub const WRITE_UPDATE_ISOLATION_LEVEL: &str = "write.update.isolation-level";

/// The isolation level of a row-level write. It picks the §5 validations the commit arms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    /// Reject concurrent conflicting DATA and concurrent conflicting DELETES.
    Serializable,
    /// Reject only concurrent conflicting DELETES; concurrent inserts are tolerated.
    Snapshot,
}

impl IsolationLevel {
    /// Parses a level name case-insensitively. An unknown name fails LOUD, never defaulted.
    pub fn parse(name: &str) -> Result<Self, DmlError> {
        match name.to_ascii_lowercase().as_str() {
            "serializable" => Ok(IsolationLevel::Serializable),
            "snapshot" => Ok(IsolationLevel::Snapshot),
            _ => Err(DmlError::InvalidProperty(format!(
                "Invalid isolation level: {name}"
            ))),
        }
    }

    /// Resolves the isolation level from the table property, defaulting to serializable as Java
    /// does. Resolution happens at PLAN time, so an invalid value fails before any scan or write.
    pub fn for_row_level_op(table: &Table, property: &str) -> Result<Self, DmlError> {
        match table.metadata().properties().get(property) {
            Some(name) => Self::parse(name),
            None => Ok(IsolationLevel::Serializable),
        }
    }
}

/// The delete-file kind a table's format version requires for merge-on-read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeOnReadDeleteKind {
    /// V2: Parquet position-delete files.
    PositionDeletes,
    /// V3: Puffin deletion vectors. The spec forbids NEW position-delete files at this version.
    DeletionVectors,
}

/// Resolves which delete-file kind this table takes. Call it BEFORE any I/O: a format rejection at
/// commit time would orphan an already written delete or data file.
pub fn merge_on_read_delete_kind(table: &Table) -> Result<MergeOnReadDeleteKind, DmlError> {
    match table.metadata().format_version() {
        FormatVersion::V2 => Ok(MergeOnReadDeleteKind::PositionDeletes),
        FormatVersion::V3 => Ok(MergeOnReadDeleteKind::DeletionVectors),
        version => Err(DmlError::Unsupported(format!(
            "merge-on-read DELETE/UPDATE needs delete files, which a {version:?} table does not \
             have — use copy-on-write instead"
        ))),
    }
}

/// The isolation-level table property for `INSERT OVERWRITE` and its accepted values. ENGINE-DEFINED
/// (this crate), NOT an Iceberg-standard property: Java/Spark expose overwrite isolation only as a
/// per-write OPTION (`SparkWriteOptions.ISOLATION_LEVEL = "isolation-level"`, read via
/// `SparkWriteConf.isolationLevel()` `parseOptional` — absent by default, in which case Spark runs NO
/// overwrite validations, `SparkWrite.java` L364-377), and this DataFusion seam has no per-write
/// options. Values: `serializable` / `snapshot` (the §5 arms) / `none` (Spark's default absent-option
/// behavior — no validation). DEFAULT: `snapshot` — a deliberate, documented divergence from Spark's
/// unvalidated default, arming the §5 recipe against the concurrent-delete-loss class.
pub const WRITE_OVERWRITE_ISOLATION_LEVEL: &str = "write.overwrite.isolation-level";
const OVERWRITE_ISOLATION_NONE: &str = "none";

/// Resolve the `INSERT OVERWRITE` isolation policy from the table properties (see
/// [`WRITE_OVERWRITE_ISOLATION_LEVEL`]): `None` = validations off (`"none"`, Spark's absent-option
/// default); `Some(level)` = arm the §5 arms for that level. Default `Some(Snapshot)`. Resolved at
/// execute time, mirroring Java's `writeConf.isolationLevel()` read inside `commit()`.
pub fn overwrite_isolation_level(table: &Table) -> Result<Option<IsolationLevel>, DmlError> {
    match table
        .metadata()
        .properties()
        .get(WRITE_OVERWRITE_ISOLATION_LEVEL)
    {
        None => Ok(Some(IsolationLevel::Snapshot)),
        Some(name) if name.eq_ignore_ascii_case(OVERWRITE_ISOLATION_NONE) => Ok(None),
        Some(name) => IsolationLevel::parse(name).map(Some),
    }
}

#[cfg(test)]
#[path = "isolation_tests.rs"]
mod tests;
