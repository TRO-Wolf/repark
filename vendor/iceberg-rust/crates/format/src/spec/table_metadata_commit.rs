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

use bytes::Bytes;
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_io::FileIO;

use super::snapshot::SnapshotRetention;
use super::table_metadata::TableMetadata;
use super::view_metadata::ViewMetadata;
use crate::catalog::MetadataLocation;

impl TableMetadata {
    /// Write staged commit output, creating a Hadoop `vN` file exclusively.
    pub async fn write_commit_metadata(
        &self,
        file_io: &FileIO,
        metadata_location: impl AsRef<str>,
    ) -> Result<()> {
        let location = metadata_location.as_ref();
        if !is_hadoop_location(location) {
            return self.write_to(file_io, location).await;
        }
        write_hadoop_version_bytes(file_io, location, serde_json::to_vec(self)?.into()).await
    }

    pub fn branch_retention(&self, branch: &str) -> SnapshotRetention {
        self.refs.get(branch).map_or_else(
            || SnapshotRetention::branch(None, None, None),
            |reference| reference.retention.clone(),
        )
    }
}

impl ViewMetadata {
    /// Write staged view commit output, creating a Hadoop `vN` file exclusively.
    pub async fn write_commit_metadata(
        &self,
        file_io: &FileIO,
        metadata_location: impl AsRef<str>,
    ) -> Result<()> {
        let location = metadata_location.as_ref();
        if !is_hadoop_location(location) {
            return self.write_to(file_io, location).await;
        }
        write_hadoop_version_bytes(file_io, location, serde_json::to_vec(self)?.into()).await
    }
}

fn is_hadoop_location(location: &str) -> bool {
    MetadataLocation::from_file_path(location).is_ok_and(|parsed| parsed.is_hadoop_convention())
}

fn version_exists_conflict(location: &str, existing: &str) -> Error {
    Error::new(
        ErrorKind::CatalogCommitConflicts,
        format!(
            "Cannot commit table metadata to {location}: version file already exists ({existing})"
        ),
    )
    .with_retryable(true)
}

async fn write_hadoop_version_bytes(
    file_io: &FileIO,
    location: &str,
    payload: Bytes,
) -> Result<()> {
    if let Ok(parsed) = MetadataLocation::from_file_path(location)
        && let Some(siblings) = parsed.hadoop_version_siblings()
    {
        for sibling in &siblings {
            if file_io.exists(sibling).await? {
                return Err(version_exists_conflict(location, sibling));
            }
        }
    }
    match file_io.write_new(location, payload.clone()).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::PreconditionFailed => {
            accept_own_version(file_io, location, &payload, error).await
        }
        Err(error) => Err(error),
    }
}

async fn accept_own_version(
    file_io: &FileIO,
    location: &str,
    payload: &Bytes,
    refusal: Error,
) -> Result<()> {
    let stored = match file_io.new_input(location) {
        Ok(version_file) => version_file.read().await,
        Err(error) => Err(error),
    };
    match stored {
        Ok(stored) if stored == *payload => Ok(()),
        Ok(_) => Err(version_exists_conflict(location, location).with_source(refusal)),
        Err(error) => Err(Error::new(
            ErrorKind::CommitStateUnknown,
            format!(
                "Commit outcome unknown for {location}: the version file exists, and reading it \
                 back to see whether this commit wrote it failed"
            ),
        )
        .with_source(error)),
    }
}
