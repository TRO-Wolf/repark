use std::collections::{BTreeSet, HashMap, HashSet};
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
use super::session_tables::{capturing_schema, notice};

#[derive(Debug, Default)]
pub(crate) struct Listing {
    listed: AtomicBool,
    failure: Mutex<Option<String>>,
}

impl Listing {
    fn failure(&self) -> Option<String> {
        self.failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[derive(Debug, Default)]
pub(crate) struct KeptListings {
    names: Mutex<HashMap<String, Vec<String>>>,
    warned: Mutex<HashSet<String>>,
}

impl KeptListings {
    fn names(&self) -> MutexGuard<'_, HashMap<String, Vec<String>>> {
        self.names.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kept(&self, namespace: &NamespaceIdent) -> Option<Vec<String>> {
        self.names().get(&namespace.to_url_string()).cloned()
    }

    fn keep(&self, namespace: &NamespaceIdent, names: Vec<String>) {
        self.names().insert(namespace.to_url_string(), names);
    }

    fn drop_name(&self, namespace: &NamespaceIdent, name: &str) {
        if let Some(names) = self.names().get_mut(&namespace.to_url_string()) {
            names.retain(|kept| kept != name);
        }
    }

    pub(super) fn forget(&self, namespace: &str) {
        self.names().remove(namespace);
    }

    pub(super) fn forget_all(&self) {
        self.names().clear();
    }

    fn first_warning(&self, namespace: &NamespaceIdent) -> bool {
        self.warned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(namespace.to_url_string())
    }
}

#[derive(Debug, Clone)]
pub(crate) enum TableListing {
    #[cfg(test)]
    Live,
    Noted(Arc<Listing>),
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
            #[cfg(test)]
            Self::Live => catalog.list_tables(&namespace).await,
            Self::Noted(listing) => match catalog.list_tables(&namespace).await {
                Ok(tables) => {
                    listing.listed.store(true, Ordering::Release);
                    Ok(tables)
                }
                Err(error) => {
                    let error = listing_failure(error, &namespace);
                    *listing
                        .failure
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) =
                        Some(error.message().to_string());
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
    catalog_name: String,
    namespace: NamespaceIdent,
    resolved: Mutex<BTreeSet<String>>,
    listings: Arc<KeptListings>,
}

pub(super) fn unlisted_schema(
    catalog: Arc<dyn Catalog>,
    catalog_name: &str,
    namespace: NamespaceIdent,
    listings: Arc<KeptListings>,
) -> Arc<dyn SchemaProvider> {
    capturing_schema(Arc::new(UnlistedSchema {
        catalog,
        catalog_name: catalog_name.to_string(),
        namespace,
        resolved: Mutex::default(),
        listings,
    }))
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

    fn left_out(&self, reason: &str) {
        if !self.listings.first_warning(&self.namespace) {
            return;
        }
        notice(format!(
            "The tables of namespace `{}` in catalog `{}` could not be listed, so a listing of \
             tables shows only those this session has named: {reason}",
            self.namespace, self.catalog_name
        ));
    }

    fn resolved(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.resolved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn listed(&self) -> Vec<String> {
        let listing = Arc::new(Listing::default());
        let names = self
            .schema(TableListing::Noted(Arc::clone(&listing)))
            .map(|directory| directory.table_names())
            .unwrap_or_default();
        if listing.listed.load(Ordering::Acquire) {
            self.resolved().clear();
            self.listings.keep(&self.namespace, names.clone());
            return names;
        }
        if let Some(reason) = listing.failure() {
            self.left_out(&reason);
        }
        Vec::new()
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
        let mut names = self
            .listings
            .kept(&self.namespace)
            .unwrap_or_else(|| self.listed());
        for name in self.resolved().iter() {
            if !names.contains(name) {
                names.push(name.clone());
            }
        }
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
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
        let ident = base_table(&self.namespace, &name);
        let registered = self
            .schema(TableListing::Present(ident.clone()))?
            .register_table(name, table)?;
        self.resolved().insert(ident.name().to_string());
        Ok(registered)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let ident = base_table(&self.namespace, name);
        let removed = self
            .schema(TableListing::Present(ident.clone()))?
            .deregister_table(name)?;
        self.resolved().remove(ident.name());
        self.listings.drop_name(&self.namespace, ident.name());
        Ok(removed)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.schema(TableListing::NotAbsent(base_table(&self.namespace, name)))
            .is_ok_and(|schema| schema.table_exist(name))
    }
}
