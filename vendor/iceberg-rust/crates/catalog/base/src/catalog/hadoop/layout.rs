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

use std::ffi::OsStr;
use std::fs::{self, DirEntry};
use std::io::ErrorKind as IoErrorKind;
use std::path::{Component, Path, PathBuf};

use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_io::path_escape::path_escape_kind;
use uuid::Uuid;

use super::versions::hadoop_listing_stem;
use crate::catalog::{NamespaceIdent, TableIdent};

const METADATA: &str = "metadata";
const METADATA_JSON: &str = ".metadata.json";
const DROPPED: &str = ".repark-dropped-";
const WHOLE_TABLE: &str = "table-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectoryKind {
    Table,
    UnnamedTable,
    FormerTable,
    Namespace,
}

#[derive(Debug, Clone)]
pub(crate) struct WarehouseLayout {
    root: PathBuf,
}

impl WarehouseLayout {
    pub(crate) fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn namespace_path(&self, namespace: &NamespaceIdent) -> Result<PathBuf> {
        let mut path = self.root.clone();
        for level in namespace.as_ref() {
            path.push(safe_segment(level, "namespace")?);
        }
        Ok(path)
    }

    pub(crate) fn table_path(&self, table: &TableIdent) -> Result<PathBuf> {
        let mut path = self.namespace_path(table.namespace())?;
        path.push(safe_segment(table.name(), "table")?);
        Ok(path)
    }

    pub(crate) fn namespaces_under(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        let Some(parent) = parent else {
            return child_directories(&self.root)?
                .into_iter()
                .filter(|(_, path)| {
                    matches!(
                        directory_kind(path),
                        DirectoryKind::Namespace | DirectoryKind::FormerTable
                    )
                })
                .map(|(name, _)| Ok(NamespaceIdent::new(name)))
                .collect();
        };
        child_directories(&self.namespace_path(parent)?)?
            .into_iter()
            .filter(|(_, path)| directory_kind(path) == DirectoryKind::Namespace)
            .map(|(name, _)| {
                let mut levels = parent.as_ref().clone();
                levels.push(name);
                NamespaceIdent::from_vec(levels)
            })
            .collect()
    }

    pub(crate) fn tables_in(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        Ok(child_directories(&self.namespace_path(namespace)?)?
            .into_iter()
            .filter(|(_, path)| directory_kind(path) == DirectoryKind::Table)
            .map(|(name, _)| TableIdent::new(namespace.clone(), name))
            .collect())
    }

    pub(crate) fn holds_namespace(&self, namespace: &NamespaceIdent) -> Result<bool> {
        let path = self.namespace_path(namespace)?;
        Ok(path.is_dir()
            && matches!(
                directory_kind(&path),
                DirectoryKind::Namespace | DirectoryKind::FormerTable
            ))
    }
}

pub(crate) fn metadata_directory(table: &Path) -> PathBuf {
    table.join(METADATA)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DroppedDirectory {
    pub(crate) holder: PathBuf,
    pub(crate) table: Option<PathBuf>,
}

pub(crate) fn dropped_holder(namespace: &Path) -> PathBuf {
    namespace.join(format!("{DROPPED}{}", Uuid::new_v4()))
}

pub(crate) fn dropped_without_holder(namespace: &Path) -> PathBuf {
    namespace.join(format!("{DROPPED}{WHOLE_TABLE}{}", Uuid::new_v4()))
}

pub(crate) fn dropped_directories(namespace: &Path) -> Result<Vec<DroppedDirectory>> {
    let mut found = Vec::new();
    for entry in entries(namespace)? {
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(|name| name.strip_prefix(DROPPED)) else {
            continue;
        };
        let holder = entry.path();
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let table = match id.strip_prefix(WHOLE_TABLE) {
            Some(id) if Uuid::parse_str(id).is_ok() => Some(holder.clone()),
            None if Uuid::parse_str(id).is_ok() => match entries(&holder)?.as_slice() {
                [only] if only.file_type().is_ok_and(|kind| kind.is_dir()) => Some(only.path()),
                _ => None,
            },
            _ => continue,
        };
        found.push(DroppedDirectory { holder, table });
    }
    Ok(found)
}

pub(crate) fn holds_table_metadata(directory: &Path) -> Result<bool> {
    let metadata = metadata_directory(directory);
    if !metadata.is_dir() {
        return Ok(false);
    }
    Ok(file_names(&metadata)?
        .iter()
        .any(|name| name.ends_with(METADATA_JSON) || is_version_file(name)))
}

pub(crate) fn table_below(directory: &Path) -> Result<Option<PathBuf>> {
    let mut pending = vec![directory.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in entries(&directory)? {
            let path = entry.path();
            let kind = entry
                .file_type()
                .map_err(|error| io_failure("look at", &path, &error))?;
            if !kind.is_dir() {
                continue;
            }
            if holds_table_metadata(&path)? {
                return Ok(Some(path));
            }
            pending.push(path);
        }
    }
    Ok(None)
}

pub(crate) fn path_text(path: &Path) -> Result<String> {
    path.to_str().map(str::to_string).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Path {} is not valid UTF-8", path.display()),
        )
    })
}

pub(crate) fn safe_segment<'name>(name: &'name str, kind: &str) -> Result<&'name str> {
    if name.starts_with(DROPPED) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid {kind} name {name:?}: names that start with {DROPPED:?} are reserved for \
                 the directories of dropped tables"
            ),
        ));
    }
    let stays_inside = !name.is_empty()
        && !name.contains('\0')
        && path_escape_kind(name).is_none()
        && Path::new(name)
            .components()
            .eq([Component::Normal(OsStr::new(name))]);
    if stays_inside {
        return Ok(name);
    }
    Err(Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Invalid {kind} name {name:?}: a name in a Hadoop catalog is one directory of the \
             warehouse, so it cannot be empty or hold a path separator or '..'"
        ),
    ))
}

pub(crate) fn local_path(location: &str) -> PathBuf {
    let bare = location
        .strip_prefix("file://")
        .or_else(|| location.strip_prefix("file:"))
        .unwrap_or(location);
    Path::new("/").join(bare)
}

pub(crate) fn same_path(expected: &Path, location: &str) -> bool {
    local_path(location).components().eq(expected.components())
}

pub(crate) fn file_names(directory: &Path) -> Result<Vec<String>> {
    Ok(entries(directory)?
        .into_iter()
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect())
}

fn directory_kind(directory: &Path) -> DirectoryKind {
    let metadata = metadata_directory(directory);
    if !metadata.is_dir() {
        return DirectoryKind::Namespace;
    }
    let mut kind = DirectoryKind::FormerTable;
    for entry in fs::read_dir(&metadata).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if is_version_file(name) {
            return DirectoryKind::Table;
        }
        if name.ends_with(METADATA_JSON) {
            kind = DirectoryKind::UnnamedTable;
        } else if kind == DirectoryKind::FormerTable && entry.path().is_dir() {
            kind = DirectoryKind::Namespace;
        }
    }
    kind
}

pub(crate) fn is_version_file(name: &str) -> bool {
    hadoop_listing_stem(name).is_some_and(|version| {
        version >= 0
            && super::versions::hadoop_metadata_names(version)
                .iter()
                .any(|known| known == name)
    })
}

pub(crate) fn remove_empty_tree(directory: &Path) -> Result<bool> {
    for entry in entries(directory)? {
        let is_directory = entry.file_type().is_ok_and(|kind| kind.is_dir());
        if !is_directory || !remove_empty_tree(&entry.path())? {
            return Ok(false);
        }
    }
    match fs::remove_dir(directory) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == IoErrorKind::NotFound => Ok(true),
        Err(error) if error.kind() == IoErrorKind::DirectoryNotEmpty => Ok(false),
        Err(error) => Err(io_failure("remove directory", directory, &error)),
    }
}

pub(crate) fn first_file(directory: &Path) -> Result<Option<PathBuf>> {
    let mut pending = vec![directory.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in entries(&directory)? {
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                pending.push(entry.path());
            } else {
                return Ok(Some(entry.path()));
            }
        }
    }
    Ok(None)
}

fn child_directories(directory: &Path) -> Result<Vec<(String, PathBuf)>> {
    Ok(entries(directory)?
        .into_iter()
        .filter(|entry| entry.path().is_dir())
        .filter_map(|entry| Some((entry.file_name().into_string().ok()?, entry.path())))
        .filter(|(name, _)| !name.starts_with(DROPPED))
        .collect())
}

fn entries(directory: &Path) -> Result<Vec<DirEntry>> {
    let listing = match fs::read_dir(directory) {
        Ok(listing) => listing,
        Err(error) if error.kind() == IoErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(io_failure("list", directory, &error)),
    };
    listing
        .collect::<std::io::Result<Vec<_>>>()
        .map_err(|error| io_failure("list", directory, &error))
}

pub(crate) fn io_failure(action: &str, path: &Path, error: &std::io::Error) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        format!("Failed to {action} {}: {error}", path.display()),
    )
}
