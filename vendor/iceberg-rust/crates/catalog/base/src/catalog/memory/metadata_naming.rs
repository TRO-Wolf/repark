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

use std::collections::HashMap;

use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::catalog::MetadataLocation;
use repark_iceberg_format::spec::TableMetadata;
use repark_iceberg_io::FileIO;

use super::MEMORY_CATALOG_METADATA_NAMING;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum MetadataNaming {
    #[default]
    Uuid,
    Hadoop,
}

impl MetadataNaming {
    pub(crate) fn from_props(props: &HashMap<String, String>) -> Result<Self> {
        match props
            .get(MEMORY_CATALOG_METADATA_NAMING)
            .map(String::as_str)
        {
            None | Some("uuid") => Ok(Self::Uuid),
            Some("hadoop") => Ok(Self::Hadoop),
            Some(other) => Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid value {other:?} for catalog property {MEMORY_CATALOG_METADATA_NAMING}: expected \"uuid\" or \"hadoop\""
                ),
            )),
        }
    }

    pub(crate) fn first_location(self, metadata: &TableMetadata) -> Result<MetadataLocation> {
        match self {
            Self::Uuid => MetadataLocation::for_metadata(metadata),
            Self::Hadoop => MetadataLocation::for_hadoop_metadata(metadata),
        }
    }

    pub(crate) fn ensure_rename_supported(self) -> Result<()> {
        match self {
            Self::Uuid => Ok(()),
            Self::Hadoop => Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "Cannot rename Hadoop tables",
            )),
        }
    }

    pub(crate) async fn write_first_metadata(
        self,
        file_io: &FileIO,
        metadata: &TableMetadata,
        location: &MetadataLocation,
    ) -> Result<()> {
        let path = location.to_string();
        match self {
            Self::Uuid => metadata.write_to(file_io, &path).await,
            Self::Hadoop => {
                metadata.write_commit_metadata(file_io, &path).await?;
                self.advance_version_hint(file_io, &path).await;
                Ok(())
            }
        }
    }

    pub(crate) async fn advance_version_hint(self, file_io: &FileIO, metadata_location: &str) {
        if self != Self::Hadoop {
            return;
        }
        let Ok(location) = MetadataLocation::from_file_path(metadata_location) else {
            return;
        };
        if let Err(error) = write_version_hint(file_io, &location).await {
            tracing::warn!(
                ?error,
                metadata_location,
                "committed Hadoop metadata but failed to write version-hint.text"
            );
        }
    }

    pub(crate) fn chain_locations(self, metadata_location: &str) -> impl Iterator<Item = String> {
        let chain = (self == Self::Hadoop)
            .then(|| MetadataLocation::from_file_path(metadata_location).ok())
            .flatten()
            .and_then(|location| location.hadoop_version())
            .zip(metadata_location.rsplit_once('/'))
            .map(|(version, (dir, _))| (version, dir.to_string()));
        chain.into_iter().flat_map(|(version, dir)| {
            (1..=version).map(move |version| format!("{dir}/v{version}.metadata.json"))
        })
    }

    pub(crate) async fn drop_metadata(
        self,
        file_io: &FileIO,
        metadata_location: &str,
    ) -> Result<()> {
        file_io.delete(metadata_location).await?;
        if self != Self::Hadoop {
            return Ok(());
        }
        let Ok(location) = MetadataLocation::from_file_path(metadata_location) else {
            return Ok(());
        };
        let (Some(version), Some((hint, _)), Some((metadata_dir, _))) = (
            location.hadoop_version(),
            location.hadoop_version_hint(),
            metadata_location.rsplit_once('/'),
        ) else {
            return Ok(());
        };
        match file_io.list(metadata_dir).await {
            Ok(files) => {
                for file in files
                    .iter()
                    .filter(|file| chain_member(metadata_dir, version, &file.location))
                {
                    file_io.delete(&file.location).await?;
                }
            }
            Err(error) if error.kind() == ErrorKind::FeatureUnsupported => {}
            Err(error) => return Err(error),
        }
        file_io.delete(hint).await
    }
}

fn chain_member(metadata_dir: &str, version: i32, listed: &str) -> bool {
    let Some((dir, _)) = listed.rsplit_once('/') else {
        return false;
    };
    storage_path(dir) == storage_path(metadata_dir)
        && MetadataLocation::from_file_path(listed)
            .ok()
            .and_then(|location| location.hadoop_version())
            .is_some_and(|listed_version| (1..=version).contains(&listed_version))
}

fn storage_path(location: &str) -> &str {
    let path = after_leading_scheme(location).unwrap_or(location);
    let path = path.strip_prefix("file:").unwrap_or(path);
    path.strip_prefix("memory:")
        .unwrap_or(path)
        .trim_start_matches('/')
}

fn after_leading_scheme(location: &str) -> Option<&str> {
    let (scheme, rest) = location.split_once(':')?;
    let rest = rest.strip_prefix("//")?;
    let mut chars = scheme.chars();
    let valid = chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    valid.then_some(rest)
}

async fn write_version_hint(file_io: &FileIO, location: &MetadataLocation) -> Result<()> {
    let Some((path, version)) = location.hadoop_version_hint() else {
        return Ok(());
    };
    file_io.new_output(path)?.write(version.into()).await
}
