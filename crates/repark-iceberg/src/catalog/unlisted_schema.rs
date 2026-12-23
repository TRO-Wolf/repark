use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::internal_datafusion_err;
use datafusion::error::{DataFusionError, Result};
use futures::FutureExt;
use iceberg::inspect::MetadataTableType;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use iceberg_datafusion::IcebergCatalogProvider;

use super::iceberg_to_datafusion;
use super::provider::NamespaceScopedCatalog;
use super::service_error::{is_absent, listing_failure, load_failure};
use super::session_tables::capturing_schema;

#[derive(Debug, Clone)]
pub(crate) enum TableListing {
    Live,
    Noted(Arc<AtomicBool>),
    Named(Vec<TableIdent>),
    Present(TableIdent),
    NotAbsent(TableIdent),
}

impl TableListing {
    pub(super) async fn tables(
        self,
        catalog: Arc<dyn Catalog>,
        namespace: NamespaceIdent,
    ) -> iceberg::Result<Vec<TableIdent>> {
        match self {
            Self::Live => catalog.list_tables(&namespace).await,
            Self::Noted(listed) => match catalog.list_tables(&namespace).await {
                Ok(tables) => {
                    listed.store(true, Ordering::Release);
                    Ok(tables)
                }
                Err(error) => {
                    let error = listing_failure(error, &namespace);
                    tracing::warn!(%error, "these tables are missing from the listing");
                    Err(error)
                }
            },
            Self::Named(tables) => Ok(tables),
            Self::Present(table) => {
                let found = catalog.table_exists(&table).await;
                present(table, found)
            }
            Self::NotAbsent(table) => {
                let found = catalog.table_exists(&table).await;
                let assumed = found.or_else(|error| Ok(!is_absent(&error)));
                present(table, assumed)
            }
        }
    }
}

fn present(table: TableIdent, found: iceberg::Result<bool>) -> iceberg::Result<Vec<TableIdent>> {
    match found {
        Ok(true) => Ok(vec![table]),
        Ok(false) => Ok(Vec::new()),
        Err(error) if is_absent(&error) => Ok(Vec::new()),
        Err(error) => Err(load_failure(error, &table)),
    }
}

#[derive(Debug)]
struct UnlistedSchema {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    directory: Arc<dyn SchemaProvider>,
    listed: Arc<AtomicBool>,
    resolved: Mutex<BTreeSet<String>>,
}

pub(super) fn unlisted_schema(
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
) -> Result<Arc<dyn SchemaProvider>> {
    let listed = Arc::new(AtomicBool::new(false));
    let noted = TableListing::Noted(Arc::clone(&listed));
    let directory = schema_over(&catalog, &namespace, noted)?;
    Ok(capturing_schema(Arc::new(UnlistedSchema {
        catalog,
        namespace,
        directory,
        listed,
        resolved: Mutex::default(),
    })))
}

pub(super) fn base_table(namespace: &NamespaceIdent, name: &str) -> TableIdent {
    let base = name
        .rsplit_once('$')
        .filter(|(base, kind)| !base.is_empty() && MetadataTableType::try_from(*kind).is_ok())
        .map_or(name, |(base, _)| base);
    TableIdent::new(namespace.clone(), base.to_string())
}

pub(super) fn schema_over(
    catalog: &Arc<dyn Catalog>,
    namespace: &NamespaceIdent,
    listing: TableListing,
) -> Result<Arc<dyn SchemaProvider>> {
    let scoped: Arc<dyn Catalog> = Arc::new(NamespaceScopedCatalog::listing(
        Arc::clone(catalog),
        namespace.clone(),
        listing,
    ));
    IcebergCatalogProvider::try_new_with_namespace_scope(scoped, [namespace.clone()])
        .now_or_never()
        .ok_or_else(|| internal_datafusion_err!("naming a table waited for the catalog"))?
        .map_err(iceberg_to_datafusion)?
        .with_uuid_as_string(true)
        .schema(&namespace.to_url_string())
        .ok_or_else(|| internal_datafusion_err!("no schema for namespace {namespace}"))
}

impl UnlistedSchema {
    fn schema(&self, listing: TableListing) -> Result<Arc<dyn SchemaProvider>> {
        schema_over(&self.catalog, &self.namespace, listing)
    }

    fn is_listed(&self) -> bool {
        self.listed.load(Ordering::Acquire)
    }

    fn resolved(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.resolved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn missing_or(
        &self,
        error: iceberg::Error,
        table: &TableIdent,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if is_absent(&error) || matches!(self.catalog.table_exists(table).await, Ok(false)) {
            self.resolved().remove(table.name());
            return Ok(None);
        }
        Err(iceberg_to_datafusion(load_failure(error, table)))
    }
}

#[async_trait]
impl SchemaProvider for UnlistedSchema {
    fn table_names(&self) -> Vec<String> {
        let names = self.directory.table_names();
        if self.is_listed() {
            return names;
        }
        self.resolved().iter().cloned().collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if self.is_listed() {
            return self.directory.table(name).await;
        }
        let table = base_table(&self.namespace, name);
        let named = self.schema(TableListing::Named(vec![table.clone()]))?;
        let failure = match named.table(name).await {
            Err(DataFusionError::External(failure)) => failure,
            Err(other) => return Err(other),
            Ok(found) => {
                self.resolved().insert(table.name().to_string());
                return Ok(found);
            }
        };
        match failure.downcast::<iceberg::Error>() {
            Ok(error) => self.missing_or(*error, &table).await,
            Err(other) => Err(DataFusionError::External(other)),
        }
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if self.is_listed() {
            return self.directory.register_table(name, table);
        }
        self.schema(TableListing::Present(base_table(&self.namespace, &name)))?
            .register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if self.is_listed() {
            return self.directory.deregister_table(name);
        }
        self.schema(TableListing::Present(base_table(&self.namespace, name)))?
            .deregister_table(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        if self.is_listed() {
            return self.directory.table_exist(name);
        }
        self.schema(TableListing::NotAbsent(base_table(&self.namespace, name)))
            .is_ok_and(|schema| schema.table_exist(name))
    }
}
