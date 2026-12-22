use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};

use iceberg::Catalog;
use repark_common::Result;
use repark_iceberg::catalog::{
    CatalogCaches, IcebergIoCounters, IcebergIoStats, ParquetFooterCacheStats,
    TableMetadataCacheStats,
};

use crate::catalog_state::CatalogRegistry;
use crate::engine_err;
use crate::session::ReparkSession;

pub(crate) fn caches_of(registry: &RwLock<CatalogRegistry>) -> Arc<CatalogCaches> {
    RwLock::read(registry)
        .unwrap_or_else(PoisonError::into_inner)
        .iceberg_caches()
}

impl ReparkSession {
    pub(crate) async fn memory_catalog_handle(
        &self,
        warehouse: &str,
        props: HashMap<String, String>,
    ) -> Result<Arc<dyn Catalog>> {
        let caches = caches_of(&self.catalogs);
        repark_iceberg::catalog::memory_catalog_cached_with_props(warehouse, &caches, &props)
            .await
            .map_err(engine_err)
    }

    pub(crate) async fn hadoop_catalog_handle(
        &self,
        warehouse: &str,
        root: &Path,
        props: &HashMap<String, String>,
    ) -> Result<Arc<dyn Catalog>> {
        let caches = caches_of(&self.catalogs);
        repark_iceberg::catalog::hadoop_catalog(warehouse, root, &caches, props)
            .await
            .map_err(engine_err)
    }

    #[must_use]
    pub fn iceberg_io_counters(&self) -> Arc<IcebergIoCounters> {
        caches_of(&self.catalogs).io_counters()
    }

    pub(crate) async fn trim_iceberg_caches(&self) {
        caches_of(&self.catalogs).trim().await;
    }

    pub async fn settle_iceberg_metadata_cache(&self) {
        caches_of(&self.catalogs).settle().await;
    }

    #[must_use]
    pub fn iceberg_metadata_cache_entries(&self) -> usize {
        caches_of(&self.catalogs).metadata_len()
    }

    #[must_use]
    pub fn iceberg_metadata_cache_stats(&self) -> Option<(u64, u64, u64)> {
        caches_of(&self.catalogs)
            .metadata_stats()
            .map(|stats| (stats.hits, stats.misses, stats.body_fetches))
    }

    #[must_use]
    pub fn iceberg_metadata_cache_report(&self) -> Option<TableMetadataCacheStats> {
        caches_of(&self.catalogs).metadata_stats()
    }

    #[must_use]
    pub fn iceberg_footer_cache_stats(&self) -> Option<ParquetFooterCacheStats> {
        caches_of(&self.catalogs).footer_stats()
    }

    #[must_use]
    pub fn iceberg_io_stats(&self) -> IcebergIoStats {
        caches_of(&self.catalogs).io_stats()
    }

    pub fn reset_iceberg_io_stats(&self) {
        caches_of(&self.catalogs).reset_io_stats();
    }
}
