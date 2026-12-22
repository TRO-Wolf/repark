use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iceberg::arrow::{ParquetFooterCache, TableFooterCache};
use iceberg::io::FileIO;
use iceberg::io::object_cache::ObjectCache;
use iceberg::memory::MemoryCatalog;
use iceberg::spec::{TableMetadataRef, TableProperties};
use iceberg::table::Table;
use iceberg::{
    CacheScope, Error, ErrorKind, NamespaceIdent, Result, TableIdent, TableMetadataCache,
    load_or_fetch_table_metadata,
};

use crate::catalog::cache_wiring::cache_credential_context;
use crate::catalog::caches::CatalogCaches;
use crate::catalog::location::{LocationBackend, classify_location_backend};

mod catalog_impl;
mod commit;
mod layout;
pub mod versions;

pub use commit::custom_location_refusal;
use layout::{WarehouseLayout, metadata_directory, path_text};
use versions::{
    TableVersion, hadoop_metadata_file, newest_listed_version, newest_version_after,
    read_version_hint,
};

const NAMESPACE_LOCATION: &str = "location";

pub(crate) struct HadoopCatalog {
    warehouse: String,
    layout: WarehouseLayout,
    file_io: FileIO,
    properties: HashMap<String, String>,
    views: MemoryCatalog,
    scope: CacheScope,
    metadata_cache: Option<Arc<TableMetadataCache>>,
    manifest_cache: Option<Arc<ObjectCache>>,
    footer_cache: Option<Arc<ParquetFooterCache>>,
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
    pub(crate) fn new(
        warehouse: &str,
        root: &Path,
        caches: &CatalogCaches,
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
        let manifest_cache = match caches.manifest_cache_bytes() {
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
            metadata_cache: caches.metadata_cache(),
            manifest_cache,
            footer_cache: caches.footer_cache(),
        })
    }

    fn metadata_directory(&self, ident: &TableIdent) -> Result<PathBuf> {
        Ok(metadata_directory(&self.layout.table_path(ident)?))
    }

    async fn find(&self, ident: &TableIdent) -> Result<Option<TableVersion>> {
        let directory = self.metadata_directory(ident)?;
        if !directory.is_dir() {
            return Ok(None);
        }
        let metadata_dir = path_text(&directory)?;
        let found = if let Some(version) = read_version_hint(&self.file_io, &metadata_dir).await {
            match hadoop_metadata_file(&self.file_io, &metadata_dir, version).await? {
                Some(location) => TableVersion { version, location },
                None if version == 0 => return Ok(None),
                None => return Err(missing_version(version, &metadata_dir)),
            }
        } else {
            let names = layout::file_names(&directory)?;
            let Some((version, name)) = newest_listed_version(names.iter().map(String::as_str))
            else {
                return Ok(None);
            };
            TableVersion {
                version,
                location: format!("{metadata_dir}/{name}"),
            }
        };
        let hinted = found.version;
        newest_version_after(&self.file_io, &metadata_dir, found)
            .await?
            .map(Some)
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

    async fn find_existing(&self, ident: &TableIdent) -> Result<TableVersion> {
        match self.find(ident).await? {
            Some(found) => Ok(found),
            None => Err(self.absent(ident)?),
        }
    }

    fn absent(&self, ident: &TableIdent) -> Result<Error> {
        if self.layout.holds_namespace(ident.namespace())? {
            return Ok(Error::new(
                ErrorKind::TableNotFound,
                format!("No such table: {ident:?}"),
            ));
        }
        Ok(no_such_namespace(ident.namespace()))
    }

    fn require_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        if self.layout.holds_namespace(namespace)? {
            return Ok(());
        }
        Err(no_such_namespace(namespace))
    }

    async fn read_version(&self, ident: &TableIdent, found: &TableVersion) -> Result<Table> {
        let identity = file_identity(&found.location);
        let metadata = load_or_fetch_table_metadata(
            &self.file_io,
            &self.scope,
            &found.location,
            self.metadata_cache
                .as_deref()
                .filter(|_| identity.is_some()),
            identity.as_deref(),
        )
        .await?;
        self.table(ident, &found.location, metadata)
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

    async fn remember(&self, location: &str, metadata: TableMetadataRef) {
        if let Some(cache) = &self.metadata_cache
            && let Some(identity) = file_identity(location)
        {
            cache
                .put(&self.scope, location, metadata, Some(identity), None)
                .await;
        }
    }
}

#[cfg(unix)]
fn file_identity(location: &str) -> Option<String> {
    use std::os::unix::fs::MetadataExt;

    let file = std::fs::metadata(location).ok()?;
    Some(format!(
        "{}:{}:{}:{}.{}",
        file.dev(),
        file.ino(),
        file.len(),
        file.mtime(),
        file.mtime_nsec()
    ))
}

#[cfg(not(unix))]
fn file_identity(location: &str) -> Option<String> {
    let file = std::fs::metadata(location).ok()?;
    let modified = file.modified().ok()?;
    let since_epoch = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some(format!("{}:{}", file.len(), since_epoch.as_nanos()))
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
