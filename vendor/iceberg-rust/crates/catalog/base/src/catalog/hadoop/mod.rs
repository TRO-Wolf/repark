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
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::spec::{TableMetadataRef, TableProperties};
use repark_iceberg_io::FileIO;
use repark_iceberg_io::io_stats::IcebergIoCounters;
use repark_iceberg_io::location::{LocationBackend, classify_location_backend};
use repark_iceberg_read::arrow::{ParquetFooterCache, TableFooterCache};
use repark_iceberg_read::cache_scope::CacheScope;
use repark_iceberg_scan::object_cache::ObjectCache;
use repark_iceberg_scan::table::Table;

use crate::catalog::cache_credential::cache_credential_context;
use crate::catalog::memory::MemoryCatalog;
use crate::catalog::{
    NamespaceIdent, TableIdent, TableMetadataCache, load_or_fetch_table_metadata,
};

mod catalog_impl;
mod commit;
mod drop;
#[cfg(test)]
#[allow(dead_code)]
mod faulty_storage_tests;
pub mod identity;
mod layout;
mod publish;
mod storage;

pub use commit::custom_location_refusal;
use identity::VersionFile;
use layout::{WarehouseLayout, metadata_directory, path_text};
pub use repark_iceberg_io::hadoop_versions as versions;
pub use storage::{TableStorageFactory, staged_version_gap};
use versions::{
    TableVersion, hadoop_metadata_file, newest_listed_version, newest_version_after,
    read_version_hint,
};

const NAMESPACE_LOCATION: &str = "location";
const LOOKUP_ATTEMPTS: usize = 8;

struct CurrentTable {
    version: TableVersion,
    identity: Option<String>,
    table: Table,
}

enum Lookup<T> {
    Found(T),
    Absent,
    Missed(Error),
}

pub struct HadoopCatalog {
    warehouse: String,
    layout: WarehouseLayout,
    pub file_io: FileIO,
    properties: HashMap<String, String>,
    views: MemoryCatalog,
    scope: CacheScope,
    metadata_cache: Option<Arc<TableMetadataCache>>,
    manifest_cache: Option<Arc<ObjectCache>>,
    footer_cache: Option<Arc<ParquetFooterCache>>,
    io_counters: Arc<IcebergIoCounters>,
}

impl std::fmt::Debug for HadoopCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HadoopCatalog")
            .field("file_io", &self.file_io)
            .field("warehouse", &self.warehouse)
            .finish_non_exhaustive()
    }
}

#[must_use]
pub fn is_local_warehouse(warehouse: &str) -> bool {
    matches!(
        classify_location_backend(warehouse),
        Ok(LocationBackend::LocalFs)
    )
}

impl HadoopCatalog {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        warehouse: &str,
        root: &Path,
        metadata_cache: Option<Arc<TableMetadataCache>>,
        manifest_cache_bytes: u64,
        footer_cache: Option<Arc<ParquetFooterCache>>,
        io_counters: Arc<IcebergIoCounters>,
        properties: HashMap<String, String>,
        file_io: FileIO,
        views: MemoryCatalog,
    ) -> Result<Self> {
        if !is_local_warehouse(warehouse) || !root.is_absolute() {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "a Hadoop catalog finds its tables in a local directory, and the warehouse \
                     {warehouse:?} is not one"
                ),
            ));
        }
        let manifest_cache = match manifest_cache_bytes {
            0 => None,
            bytes => Some(Arc::new(ObjectCache::new_with_capacity(
                file_io.clone(),
                bytes,
            ))),
        };
        let scope = CacheScope::for_catalog(
            format!("hadoop:{warehouse}"),
            cache_credential_context(&properties),
            &properties,
        );
        Ok(Self {
            warehouse: warehouse.to_string(),
            layout: WarehouseLayout::new(root.to_path_buf()),
            file_io,
            properties,
            views,
            scope,
            metadata_cache,
            manifest_cache,
            footer_cache,
            io_counters,
        })
    }

    fn metadata_directory(&self, ident: &TableIdent) -> Result<PathBuf> {
        Ok(metadata_directory(&self.layout.table_path(ident)?))
    }

    async fn find_once(&self, ident: &TableIdent) -> Result<Lookup<TableVersion>> {
        let directory = self.metadata_directory(ident)?;
        if !directory.is_dir() {
            return Ok(Lookup::Absent);
        }
        let metadata_dir = path_text(&directory)?;
        let found = if let Some(version) = read_version_hint(&self.file_io, &metadata_dir).await {
            match hadoop_metadata_file(&self.file_io, &metadata_dir, version).await? {
                Some(location) => TableVersion { version, location },
                None if version == 0 => return Ok(Lookup::Absent),
                None => return Ok(Lookup::Missed(missing_version(version, &metadata_dir))),
            }
        } else {
            let names = layout::file_names(&directory)?;
            let Some((version, name)) = newest_listed_version(names.iter().map(String::as_str))
            else {
                return Ok(Lookup::Absent);
            };
            TableVersion {
                version,
                location: format!("{metadata_dir}/{name}"),
            }
        };
        let hinted = found.version;
        newest_version_after(&self.file_io, &metadata_dir, found)
            .await?
            .map(Lookup::Found)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "cannot find the newest version of table {ident}: more than {} metadata \
                         files follow version {hinted} under {metadata_dir}",
                        versions::HINT_WALK_LIMIT
                    ),
                )
            })
    }

    async fn load_once(&self, ident: &TableIdent) -> Result<Lookup<CurrentTable>> {
        match self.find_once(ident).await? {
            Lookup::Found(version) => self.read_version(ident, version).await,
            Lookup::Absent => Ok(Lookup::Absent),
            Lookup::Missed(error) => Ok(Lookup::Missed(error)),
        }
    }

    async fn find(&self, ident: &TableIdent) -> Result<Option<TableVersion>> {
        let directory = self.metadata_directory(ident)?;
        settle(&directory, || self.find_once(ident)).await
    }

    async fn current(&self, ident: &TableIdent) -> Result<Option<CurrentTable>> {
        let directory = self.metadata_directory(ident)?;
        settle(&directory, || self.load_once(ident)).await
    }

    async fn existing(&self, ident: &TableIdent) -> Result<CurrentTable> {
        match self.current(ident).await? {
            Some(found) => Ok(found),
            None => Err(self.absent(ident)?),
        }
    }

    fn absent(&self, ident: &TableIdent) -> Result<Error> {
        if self.layout.holds_namespace(ident.namespace())? {
            return Ok(no_such_table(ident));
        }
        Ok(no_such_namespace(ident.namespace()))
    }

    fn require_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        if self.layout.holds_namespace(namespace)? {
            return Ok(());
        }
        Err(no_such_namespace(namespace))
    }

    async fn read_version(
        &self,
        ident: &TableIdent,
        version: TableVersion,
    ) -> Result<Lookup<CurrentTable>> {
        let path = Path::new(&version.location);
        let file = match VersionFile::read(path) {
            Ok(Some(file)) => Some(file),
            Ok(None) => return Ok(Lookup::Missed(vanished(&version.location))),
            Err(_) => None,
        };
        let identity = file.as_ref().and_then(VersionFile::object_version);
        let loaded = load_or_fetch_table_metadata(
            &self.file_io,
            &self.scope,
            &version.location,
            self.metadata_cache
                .as_deref()
                .filter(|_| identity.is_some()),
            identity.as_deref(),
        )
        .await;
        let metadata = match loaded {
            Ok(metadata) if file.as_ref().is_none_or(|file| file.describes(&metadata)) => metadata,
            Ok(_) => {
                self.forget(&version.location).await;
                return Ok(Lookup::Missed(changed_while_read(&version.location)));
            }
            Err(error) if VersionFile::read(path).ok().flatten() != file => {
                return Ok(Lookup::Missed(error));
            }
            Err(error) => return Err(error),
        };
        let table = self.table(ident, &version.location, metadata)?;
        Ok(Lookup::Found(CurrentTable {
            version,
            identity,
            table,
        }))
    }

    fn table(
        &self,
        ident: &TableIdent,
        location: &str,
        metadata: TableMetadataRef,
    ) -> Result<Table> {
        let mut builder = Table::builder()
            .file_io(self.file_io.clone())
            .identifier(ident.clone())
            .metadata(metadata)
            .metadata_location(location);
        if let Some(cache) = &self.manifest_cache {
            builder = builder.object_cache(Arc::clone(cache));
        }
        if let Some(cache) = &self.footer_cache {
            builder =
                builder.footer_cache(TableFooterCache::new(Arc::clone(cache), self.scope.clone()));
        }
        builder.build()
    }

    async fn forget(&self, location: &str) {
        if let Some(cache) = &self.metadata_cache {
            cache.invalidate(&self.scope, location).await;
        }
    }

    async fn remember(&self, location: &str, identity: String, metadata: TableMetadataRef) {
        if let Some(cache) = &self.metadata_cache {
            cache
                .put(&self.scope, location, metadata, Some(identity), None)
                .await;
        }
    }
}

async fn settle<T, Attempt, Outcome>(directory: &Path, attempt: Attempt) -> Result<Option<T>>
where
    Attempt: Fn() -> Outcome,
    Outcome: Future<Output = Result<Lookup<T>>>,
{
    let mut missed = None;
    for _ in 0..LOOKUP_ATTEMPTS {
        match attempt().await? {
            Lookup::Found(found) => return Ok(Some(found)),
            Lookup::Absent => return Ok(None),
            Lookup::Missed(error) => missed = Some(error),
        }
    }
    match missed {
        Some(error) if directory.is_dir() => Err(error),
        _ => Ok(None),
    }
}

fn no_such_table(ident: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("No such table: {ident:?}"),
    )
}

fn no_such_namespace(namespace: &NamespaceIdent) -> Error {
    Error::new(
        ErrorKind::NamespaceNotFound,
        format!("No such namespace: {namespace:?}"),
    )
}

fn missing_version(version: i32, metadata_dir: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("Metadata file for version {version} is missing under {metadata_dir}"),
    )
}

fn vanished(location: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("Metadata file {location} is missing"),
    )
}

fn changed_while_read(location: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("Metadata file {location} was replaced while it was read"),
    )
}

fn refuse_relocated_metadata(properties: &HashMap<String, String>) -> Result<()> {
    if properties.contains_key(TableProperties::PROPERTY_WRITE_METADATA_LOCATION) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Hadoop path-based tables cannot relocate metadata",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
