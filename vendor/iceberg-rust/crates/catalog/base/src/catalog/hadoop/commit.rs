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

use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::spec::{ManifestStatus, TableMetadata, TableMetadataRef};
use repark_iceberg_io::io_stats::IcebergIoOp;
use repark_iceberg_scan::table::Table;

use super::identity::VersionFile;
use super::layout::{io_failure, is_version_file, local_path, path_text, same_path};
use super::publish::{StagedFile, table_is_gone};
use super::versions::{VERSION_HINT, hadoop_listing_stem, hadoop_metadata_file};
use super::{CurrentTable, HadoopCatalog, refuse_relocated_metadata};
use crate::catalog::{TableCommit, TableIdent};

const CREATE_ATTEMPTS: usize = 16;

impl HadoopCatalog {
    pub(super) async fn commit_first_version(
        &self,
        ident: &TableIdent,
        metadata: TableMetadataRef,
        is_staged: bool,
    ) -> Result<Table> {
        refuse_relocated_metadata(metadata.properties())?;
        self.require_namespace(ident.namespace())?;
        self.refuse_view_name(ident).await?;
        if self.find(ident).await?.is_some() {
            return Err(table_exists(ident));
        }
        if !is_staged {
            create_directory(ident, &self.metadata_directory(ident)?)?;
        }
        let known = (!is_staged).then(|| metadata.clone());
        self.publish(ident, 1, metadata, None, known.as_deref())
            .await
            .map_err(|error| match error.kind() {
                ErrorKind::CatalogCommitConflicts => table_exists(ident).with_source(error),
                ErrorKind::TableNotFound => lost_files(ident).with_source(error),
                _ => error,
            })
    }

    pub(super) async fn commit_update(&self, commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let base = commit.base_metadata_location().map(str::to_string);
        let CurrentTable {
            version: current,
            identity,
            table,
        } = self.existing(&ident).await?;
        let known = table.metadata_ref();
        let recreated = commit
            .base_table()
            .is_some_and(|base| base.metadata().uuid() != table.metadata().uuid());
        if recreated || base.as_deref() != Some(current.location.as_str()) {
            return Err(moved_since(&ident, base.as_deref(), &current.location));
        }
        let staged = commit.apply(table)?;
        let location = staged.metadata_location_result()?.to_string();
        let version =
            version_of(&location).ok_or_else(|| outside_version_names(&ident, &location))?;
        let base = (Path::new(&current.location), identity.as_deref());
        self.refuse_version_gap(&ident, version, base).await?;
        let table = self
            .publish(
                &ident,
                version,
                staged.metadata_ref(),
                Some(base),
                Some(&known),
            )
            .await?;
        self.forget(&current.location).await;
        Ok(table)
    }

    pub(super) async fn commit_replacement(
        &self,
        staged: &Table,
        expected: Option<&str>,
    ) -> Result<Table> {
        let ident = staged.identifier().clone();
        let staged_location = staged.metadata_location_result()?.to_string();
        let base = match expected {
            Some(expected) => expected.to_string(),
            None => self.existing(&ident).await?.version.location,
        };
        let version = version_of(&base)
            .and_then(|version| version.checked_add(1))
            .ok_or_else(|| outside_version_names(&ident, &base))?;
        let location = self.version_location(&ident, version)?;
        let published = if same_path(Path::new(&location), &staged_location) {
            if let Some(later) = self.later_version(&ident, version).await?
                && !self.follows(&later, &location, staged.metadata()).await?
            {
                if identity_of(&location, staged.metadata()).is_none() {
                    return Err(table_is_gone(Path::new(&location)));
                }
                self.file_io.delete(&location).await?;
                return Err(version_gap(&ident, version, &later));
            }
            let identity = identity_of(&location, staged.metadata());
            self.committed(&ident, version, staged.metadata_ref(), identity)
                .await
        } else if version_of(&staged_location).is_some() {
            self.discard_staged(&staged_location).await;
            return Err(outside_version_names(&ident, &staged_location));
        } else {
            let published = self.publish_beside(staged, &base, version).await;
            if published
                .as_ref()
                .is_err_and(|error| error.kind() == ErrorKind::TableNotFound)
            {
                self.discard_staged(&staged_location).await;
            }
            published
        }?;
        self.forget(&base).await;
        Ok(published)
    }

    async fn publish_beside(&self, staged: &Table, base: &str, version: i32) -> Result<Table> {
        let ident = staged.identifier();
        let current = self.existing(ident).await?;
        let recreated = current.table.metadata().uuid() != staged.metadata().uuid();
        if recreated || current.version.location != base {
            return Err(moved_since(ident, Some(base), &current.version.location));
        }
        let base = (Path::new(base), current.identity.as_deref());
        self.refuse_version_gap(ident, version, base).await?;
        let known = Some(current.table.metadata());
        let table = self
            .publish(ident, version, staged.metadata_ref(), Some(base), known)
            .await?;
        self.discard_staged(staged.metadata_location_result()?)
            .await;
        Ok(table)
    }

    async fn publish(
        &self,
        ident: &TableIdent,
        version: i32,
        metadata: TableMetadataRef,
        base: Option<(&Path, Option<&str>)>,
        known: Option<&TableMetadata>,
    ) -> Result<Table> {
        let directory = path_text(&self.metadata_directory(ident)?)?;
        let location = self.version_location(ident, version)?;
        if let Some(existing) = hadoop_metadata_file(&self.file_io, &directory, version).await? {
            return Err(version_taken(&location, &existing));
        }
        let bytes = serde_json::to_vec(metadata.as_ref())?;
        self.count_write(&location, bytes.len());
        let staged = StagedFile::beside(Path::new(&location), &bytes)?;
        if let Some((file, identity)) = base {
            staged.require(file, identity)?;
        }
        if let Some(missing) = self.missing_own_file(ident, &metadata, known).await? {
            if let Some((file, identity)) = base {
                staged.require(file, identity)?;
            }
            if !self.layout.table_path(ident)?.is_dir() {
                return Err(table_is_gone(Path::new(&location)));
            }
            return Err(own_file_missing(ident, &missing));
        }
        let written = staged.publish().map_err(|error| match error.kind() {
            ErrorKind::PreconditionFailed => version_taken(&location, &location).with_source(error),
            _ => error,
        })?;
        let identity =
            written.and_then(|written| VersionFile::written(&written, &metadata).object_version());
        self.committed(ident, version, metadata, identity).await
    }

    fn count_write(&self, location: &str, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.io_counters
            .record_path(IcebergIoOp::Write, location, 1, bytes);
    }

    async fn missing_own_file(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
        known: Option<&TableMetadata>,
    ) -> Result<Option<PathBuf>> {
        let table = self.layout.table_path(ident)?;
        let missing = |location: &str| {
            let path = local_path(location);
            (path.starts_with(&table) && !path.exists()).then_some(path)
        };
        for snapshot in metadata.snapshots() {
            let id = snapshot.snapshot_id();
            if known.is_some_and(|known| known.snapshot_by_id(id).is_some()) {
                continue;
            }
            if let Some(path) = missing(snapshot.manifest_list()) {
                return Ok(Some(path));
            }
            let manifests = snapshot.load_manifest_list(&self.file_io, metadata).await?;
            for manifest in manifests.entries() {
                if manifest.added_snapshot_id != id {
                    continue;
                }
                if let Some(path) = missing(&manifest.manifest_path) {
                    return Ok(Some(path));
                }
                let files = manifest.load_manifest(&self.file_io).await?;
                let lost = files
                    .entries()
                    .iter()
                    .filter(|entry| {
                        entry.status() == ManifestStatus::Added && entry.snapshot_id() == Some(id)
                    })
                    .find_map(|entry| missing(entry.data_file().file_path()));
                if lost.is_some() {
                    return Ok(lost);
                }
            }
        }
        Ok(None)
    }

    pub(super) async fn discard_staged(&self, staged_location: &str) {
        if let Err(error) = self.file_io.delete(staged_location).await {
            tracing::warn!(
                target: "repark_iceberg::catalog::hadoop::commit",
                ?error,
                staged_location,
                "failed to delete the file of a staged table that is published or refused"
            );
        }
    }

    pub(super) fn refuse_custom_location(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
    ) -> Result<()> {
        let expected = self.layout.table_path(ident)?;
        match custom_location_refusal(&expected, metadata.location()) {
            Some(refusal) => Err(Error::new(ErrorKind::DataInvalid, refusal)),
            None => Ok(()),
        }
    }

    fn version_location(&self, ident: &TableIdent, version: i32) -> Result<String> {
        let directory = path_text(&self.metadata_directory(ident)?)?;
        Ok(format!("{directory}/v{version}.metadata.json"))
    }

    async fn committed(
        &self,
        ident: &TableIdent,
        version: i32,
        metadata: TableMetadataRef,
        identity: Option<String>,
    ) -> Result<Table> {
        let location = self.version_location(ident, version)?;
        if let Some(identity) = identity {
            if let Err(error) = self.publish_hint(&location, version, &identity) {
                tracing::warn!(
                    target: "repark_iceberg::catalog::hadoop::commit",
                    ?error,
                    location,
                    "committed Hadoop metadata but failed to write version-hint.text"
                );
            }
            self.remember(&location, identity, metadata.clone()).await;
        }
        self.table(ident, &location, metadata)
    }

    fn publish_hint(&self, location: &str, version: i32, identity: &str) -> Result<()> {
        let committed = Path::new(location);
        let hint = committed.with_file_name(VERSION_HINT);
        let text = version.to_string();
        self.count_write(&path_text(&hint)?, text.len());
        let staged = StagedFile::beside(&hint, text.as_bytes())?;
        staged.require(committed, Some(identity))?;
        staged.replace()
    }

    pub async fn refuse_version_gap(
        &self,
        ident: &TableIdent,
        version: i32,
        (base, identity): (&Path, Option<&str>),
    ) -> Result<()> {
        let Some(later) = self.later_version(ident, version).await? else {
            return Ok(());
        };
        let metadata_dir = path_text(&self.metadata_directory(ident)?)?;
        if hadoop_metadata_file(&self.file_io, &metadata_dir, version)
            .await?
            .is_some()
        {
            return Ok(());
        }
        if VersionFile::still_at(base, identity) {
            Err(version_gap(ident, version, &later))
        } else {
            Err(table_is_gone(Path::new(
                &self.version_location(ident, version)?,
            )))
        }
    }

    async fn later_version(&self, ident: &TableIdent, version: i32) -> Result<Option<String>> {
        let metadata_dir = path_text(&self.metadata_directory(ident)?)?;
        match version.checked_add(1) {
            Some(after) => hadoop_metadata_file(&self.file_io, &metadata_dir, after).await,
            None => Err(outside_version_names(ident, &version.to_string())),
        }
    }

    async fn follows(&self, later: &str, location: &str, own: &TableMetadata) -> Result<bool> {
        let metadata = match TableMetadata::read_from(&self.file_io, later).await {
            Ok(metadata) => metadata,
            Err(_) if matches!(VersionFile::read(Path::new(later)), Ok(None)) => {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        Ok(metadata.uuid() == own.uuid()
            && metadata.metadata_log().iter().any(|entry| {
                entry.timestamp_ms == own.last_updated_ms()
                    && same_path(Path::new(location), &entry.metadata_file)
            }))
    }
}

fn create_directory(ident: &TableIdent, directory: &Path) -> Result<()> {
    for _ in 1..CREATE_ATTEMPTS {
        match std::fs::create_dir_all(directory) {
            Err(error) if removed_meanwhile(directory, &error) => {}
            created => {
                return created.map_err(|error| io_failure("create directory", directory, &error));
            }
        }
    }
    std::fs::create_dir_all(directory).map_err(|error| {
        let failure = io_failure("create directory", directory, &error);
        if removed_meanwhile(directory, &error) {
            lost_files(ident).with_source(failure)
        } else {
            failure
        }
    })
}

fn removed_meanwhile(directory: &Path, error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::NotFound
    ) && directory
        .ancestors()
        .find_map(present_as_directory)
        .unwrap_or(false)
}

fn present_as_directory(entry: &Path) -> Option<bool> {
    let found = std::fs::symlink_metadata(entry).ok()?;
    Some(if found.file_type().is_symlink() {
        std::fs::metadata(entry).is_ok_and(|target| target.is_dir())
    } else {
        found.is_dir()
    })
}

fn identity_of(location: &str, own: &TableMetadata) -> Option<String> {
    VersionFile::read(Path::new(location))
        .ok()
        .flatten()
        .filter(|found| found.describes(own))
        .and_then(|found| found.object_version())
}

#[must_use]
pub fn custom_location_refusal(expected: &Path, got: &str) -> Option<String> {
    (!same_path(expected, got)).then(|| {
        format!(
            "Cannot set a custom location for a path-based table. Expected {} but got {got}",
            expected.display()
        )
    })
}

fn version_gap(ident: &TableIdent, version: i32, later: &str) -> Error {
    gap(&format!("table {ident}"), version, later)
}

pub(super) fn version_gap_at(target: &Path, version: i32, later: &Path) -> Error {
    let table = target.parent().and_then(Path::parent).unwrap_or(target);
    gap(
        &format!("the table at {}", table.display()),
        version,
        &later.display().to_string(),
    )
}

fn gap(table: &str, version: i32, later: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Cannot commit version {version} of {table}: that version is missing, but \
             {later} exists. The next reader would take the older file for the newest version and \
             this commit would be lost. Repair the metadata directory first: restore version \
             {version}, or move the later files away if they are not part of the table"
        ),
    )
    .with_nothing_committed()
}

pub(super) fn version_of(location: &str) -> Option<i32> {
    let name = location.rsplit('/').next()?;
    is_version_file(name)
        .then(|| hadoop_listing_stem(name))
        .flatten()
}

fn outside_version_names(ident: &TableIdent, location: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("{location} does not name a next version of table {ident}"),
    )
}

fn version_taken(location: &str, existing: &str) -> Error {
    Error::new(
        ErrorKind::CatalogCommitConflicts,
        format!(
            "Cannot commit table metadata to {location}: version file already exists ({existing})"
        ),
    )
    .with_retryable(true)
}

fn own_file_missing(ident: &TableIdent, file: &Path) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Cannot commit to table {ident}: {} does not exist, and this commit adds it. \
             Another session dropped the table while this statement wrote it, or removed the \
             file. Nothing was committed",
            file.display()
        ),
    )
}

fn lost_files(ident: &TableIdent) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Cannot create table {ident}: another session removed its directory while it was \
             written. Run the statement again"
        ),
    )
}

fn table_exists(ident: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableAlreadyExists,
        format!("Cannot create table {ident:?}. Table already exists."),
    )
}

fn moved_since(ident: &TableIdent, base: Option<&str>, current: &str) -> Error {
    Error::new(
        ErrorKind::CatalogCommitConflicts,
        format!(
            "Cannot commit to table {ident:?} on the base {} because it has been concurrently \
             modified to {current}",
            base.unwrap_or("<none>")
        ),
    )
    .with_retryable(true)
}
