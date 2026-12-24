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

use std::fs;
use std::io::{self, ErrorKind as IoErrorKind};
use std::path::{Path, PathBuf};

use repark_iceberg_error::{Error, ErrorKind, Result};

use crate::catalog::TableIdent;

use super::layout::{
    DroppedDirectory, WarehouseLayout, dropped_directories, dropped_holder, dropped_without_holder,
    table_below,
};
use super::no_such_table;

const TABLE_DEPTH: usize = 2;
const MOVE_ATTEMPTS: usize = 5;
const NOT_SEARCHED: &str = "could not be searched for another table";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum TableDirectory {
    Own(PathBuf),
    Link(PathBuf),
}

#[derive(Debug)]
pub(super) struct SetAside {
    pub(super) origin: PathBuf,
    pub(super) holder: PathBuf,
    pub(super) table: PathBuf,
}

pub(super) fn remove_table(layout: &WarehouseLayout, ident: &TableIdent) -> Result<()> {
    let directory = match droppable(layout, ident)? {
        TableDirectory::Link(link) => {
            fs::remove_file(&link).map_err(|error| not_moved(ident, &link, &error))?;
            link
        }
        TableDirectory::Own(directory) => {
            let aside = set_aside(ident, &directory, |holder| fs::create_dir(holder))?;
            refuse_new_table_inside(ident, &aside)?;
            discard(&aside.holder, &aside.table);
            directory
        }
    };
    if let Some(namespace) = directory.parent() {
        finish_earlier_drops(namespace);
    }
    Ok(())
}

pub(super) fn droppable(layout: &WarehouseLayout, ident: &TableIdent) -> Result<TableDirectory> {
    let path = layout.table_path(ident)?;
    let root = resolved(ident, layout.root())?;
    let namespace = resolved(ident, &layout.namespace_path(ident.namespace())?)?;
    let target = resolved(ident, &path)?;
    if target == root {
        return Err(refused(ident, &path, &target, "is the warehouse root"));
    }
    let Ok(inside) = target.strip_prefix(&root) else {
        let reason = format!("lies outside the warehouse {}", root.display());
        return Err(refused(ident, &path, &target, &reason));
    };
    if inside.components().count() < TABLE_DEPTH || namespace.starts_with(&target) {
        return Err(refused(ident, &path, &target, "is a namespace directory"));
    }
    let directory = namespace.join(ident.name());
    let kind =
        fs::symlink_metadata(&directory).map_err(|error| not_moved(ident, &directory, &error))?;
    if kind.is_symlink() {
        return Ok(TableDirectory::Link(directory));
    }
    match table_below(&directory) {
        Ok(None) => Ok(TableDirectory::Own(directory)),
        Ok(Some(other)) => Err(holds_another(ident, &directory, &other)),
        Err(error) => Err(refused(ident, &directory, &directory, NOT_SEARCHED).with_source(error)),
    }
}

pub(super) fn set_aside(
    ident: &TableIdent,
    directory: &Path,
    create_holder: impl Fn(&Path) -> io::Result<()>,
) -> Result<SetAside> {
    let (Some(namespace), Some(name)) = (directory.parent(), directory.file_name()) else {
        return Err(no_such_table(ident));
    };
    let mut attempts = 1..=MOVE_ATTEMPTS;
    loop {
        let mut holder = dropped_holder(namespace);
        let table = match create_holder(&holder) {
            Ok(()) => holder.join(name),
            Err(error) if disk_is_full(&error) => {
                holder = dropped_without_holder(namespace);
                holder.clone()
            }
            Err(error) => return Err(not_moved(ident, directory, &error)),
        };
        let Err(error) = fs::rename(directory, &table) else {
            return Ok(SetAside {
                origin: directory.to_path_buf(),
                holder,
                table,
            });
        };
        let _ = fs::remove_dir(&holder);
        let holder_was_swept = error.kind() == IoErrorKind::NotFound && directory.exists();
        if !holder_was_swept || attempts.next().is_none() {
            return Err(not_moved(ident, directory, &error));
        }
    }
}

pub(super) fn refuse_new_table_inside(ident: &TableIdent, aside: &SetAside) -> Result<()> {
    let refusal = match table_below(&aside.table) {
        Ok(None) => return Ok(()),
        Ok(Some(other)) => {
            let other = other
                .strip_prefix(&aside.table)
                .map_or_else(|_| other.clone(), |inside| aside.origin.join(inside));
            holds_another(ident, &aside.origin, &other)
        }
        Err(error) => refused(ident, &aside.origin, &aside.origin, NOT_SEARCHED).with_source(error),
    };
    if let Err(error) = fs::rename(&aside.table, &aside.origin) {
        return Err(Error::new(
            ErrorKind::Unexpected,
            format!(
                "{}. Its directory is now {}, because it could not be moved back: {error}",
                refusal.message(),
                aside.table.display()
            ),
        ));
    }
    let _ = fs::remove_dir(&aside.holder);
    Err(refusal)
}

pub(super) fn discard(holder: &Path, table: &Path) {
    let Err(error) = fs::remove_dir_all(holder) else {
        return;
    };
    if fs::symlink_metadata(table).is_ok_and(|kind| kind.is_dir()) {
        for entry in fs::read_dir(table).into_iter().flatten().flatten() {
            let path = entry.path();
            if fs::remove_dir_all(&path).is_err() {
                let _ = fs::remove_file(&path);
            }
        }
    }
    if fs::remove_dir_all(holder).is_err() && fs::symlink_metadata(holder).is_ok() {
        tracing::warn!(
            target: "repark_iceberg::catalog::hadoop::drop",
            %error,
            directory = %holder.display(),
            "the table is dropped, but some of its files could not be deleted. The next DROP TABLE \
             or DROP NAMESPACE in this namespace tries again"
        );
    }
}

pub(super) fn finish_drops_in_namespace(root: &Path, namespace: &Path) {
    let (Ok(root), Ok(namespace)) = (fs::canonicalize(root), fs::canonicalize(namespace)) else {
        return;
    };
    if namespace != root && namespace.starts_with(&root) {
        finish_earlier_drops(&namespace);
    }
}

pub(super) fn finish_earlier_drops(namespace: &Path) {
    let dropped = match dropped_directories(namespace) {
        Ok(dropped) => dropped,
        Err(error) => {
            tracing::warn!(
                target: "repark_iceberg::catalog::hadoop::drop",
                %error,
                "could not look for the files of earlier drops"
            );
            return;
        }
    };
    for DroppedDirectory { holder, table } in dropped {
        let Some(table) = table else {
            let _ = fs::remove_dir(&holder);
            continue;
        };
        match table_below(&table) {
            Ok(None) => discard(&holder, &table),
            Ok(Some(other)) => tracing::warn!(
                target: "repark_iceberg::catalog::hadoop::drop",
                directory = %holder.display(),
                table = %other.display(),
                "the directory of an earlier drop holds another table and is kept"
            ),
            Err(error) => tracing::warn!(
                target: "repark_iceberg::catalog::hadoop::drop",
                %error,
                directory = %holder.display(),
                "the directory of an earlier drop could not be searched and is kept"
            ),
        }
    }
}

fn disk_is_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        IoErrorKind::StorageFull | IoErrorKind::QuotaExceeded
    )
}

fn resolved(ident: &TableIdent, path: &Path) -> Result<PathBuf> {
    fs::canonicalize(path).map_err(|error| not_moved(ident, path, &error))
}

fn not_moved(ident: &TableIdent, directory: &Path, error: &io::Error) -> Error {
    if error.kind() == IoErrorKind::NotFound {
        return no_such_table(ident);
    }
    Error::new(
        ErrorKind::Unexpected,
        format!(
            "Cannot drop table {ident}: its directory {} could not be moved aside: {error}. \
             Nothing was deleted",
            directory.display()
        ),
    )
}

fn refused(ident: &TableIdent, path: &Path, target: &Path, reason: &str) -> Error {
    let resolves = if path == target {
        String::new()
    } else {
        format!(", which resolves to {},", target.display())
    };
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Cannot drop table {ident}: its directory {}{resolves} {reason}. Nothing was deleted",
            path.display()
        ),
    )
}

fn holds_another(ident: &TableIdent, directory: &Path, other: &Path) -> Error {
    let reason = format!("holds another table at {}", other.display());
    refused(ident, directory, directory, &reason)
}
