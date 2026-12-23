use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::{exec_err, not_impl_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::TableType;
use futures::executor::block_on;
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use super::service_error::is_absent;
use super::session_tables::capturing_schema;
use super::unlisted_schema::{TableListing, base_table, schema_over};

const NAMESPACE_SEPARATOR: char = '\u{1f}';

pub type SchemaWrap =
    Arc<dyn Fn(&str, Arc<dyn SchemaProvider>) -> Arc<dyn SchemaProvider> + Send + Sync>;

pub struct LiveCatalogProvider {
    catalog: Arc<dyn Catalog>,
    schemas: RwLock<Schemas>,
}

#[derive(Default)]
struct Schemas {
    asked: HashMap<String, Arc<dyn SchemaProvider>>,
    registered: HashMap<String, Arc<dyn SchemaProvider>>,
    wrap: Option<SchemaWrap>,
}

impl fmt::Debug for LiveCatalogProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReparkCatalogProvider")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

impl LiveCatalogProvider {
    #[must_use]
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self {
            catalog,
            schemas: RwLock::default(),
        }
    }

    pub fn wrap_schemas(&self, wrap: SchemaWrap) {
        let mut schemas = self.write();
        schemas.wrap = Some(wrap);
        schemas.asked.clear();
    }

    pub(super) fn serves(&self, catalog: &Arc<dyn Catalog>) -> bool {
        Arc::ptr_eq(&self.catalog, catalog)
    }

    fn read(&self) -> RwLockReadGuard<'_, Schemas> {
        self.schemas.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Schemas> {
        self.schemas.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn live_schema(&self, name: &str, namespace: NamespaceIdent) -> Arc<dyn SchemaProvider> {
        if let Some(schema) = self.read().asked.get(name) {
            return Arc::clone(schema);
        }
        let live: Arc<dyn SchemaProvider> = Arc::new(LiveSchemaProvider {
            catalog: Arc::clone(&self.catalog),
            namespace,
        });
        let mut schemas = self.write();
        let schema = match &schemas.wrap {
            Some(wrap) => wrap(name, live),
            None => live,
        };
        Arc::clone(schemas.asked.entry(name.to_string()).or_insert(schema))
    }
}

impl CatalogProvider for LiveCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        let mut names: BTreeSet<String> = self.read().registered.keys().cloned().collect();
        match block_on(self.catalog.list_namespaces(None)) {
            Ok(namespaces) => names.extend(namespaces.iter().map(NamespaceIdent::to_url_string)),
            Err(error) => {
                tracing::warn!(?error, "could not list the namespaces of the catalog");
            }
        }
        names.into_iter().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let namespace = NamespaceIdent::from_strs(name.split(NAMESPACE_SEPARATOR)).ok()?;
        match block_on(self.catalog.namespace_exists(&namespace)) {
            Ok(false) => self.read().registered.get(name).cloned(),
            Ok(true) | Err(_) => Some(self.live_schema(name, namespace)),
        }
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.write().registered.insert(name.to_string(), schema))
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        let Some(schema) = self.read().registered.get(name).cloned() else {
            return not_impl_err!(
                "DROP SCHEMA {name}: this statement does not drop a namespace of the warehouse"
            );
        };
        let tables = schema.table_names();
        if !cascade && !tables.is_empty() {
            return exec_err!(
                "Cannot drop schema {name} because other tables depend on it: {}",
                tables.join(", ")
            );
        }
        Ok(self.write().registered.remove(name))
    }
}

#[derive(Debug)]
struct LiveSchemaProvider {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
}

impl LiveSchemaProvider {
    fn schema_naming(&self, tables: Vec<TableIdent>) -> Result<Arc<dyn SchemaProvider>> {
        schema_over(&self.catalog, &self.namespace, TableListing::Named(tables))
            .map(capturing_schema)
    }

    fn schema_on_disk(&self, name: &str) -> Result<Arc<dyn SchemaProvider>> {
        let mut tables = vec![base_table(&self.namespace, name)];
        tables.retain(|_| self.table_exist(name));
        self.schema_naming(tables)
    }
}

#[async_trait]
impl SchemaProvider for LiveSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        match block_on(self.catalog.list_tables(&self.namespace)) {
            Ok(tables) => tables
                .iter()
                .map(|table| table.name().to_string())
                .collect(),
            Err(error) if is_absent(&error) => Vec::new(),
            Err(error) => {
                tracing::warn!(?error, namespace = %self.namespace, "could not list the tables");
                Vec::new()
            }
        }
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let schema = self.schema_naming(vec![base_table(&self.namespace, name)])?;
        match schema.table(name).await {
            Err(error) if names_nothing(&error) => Ok(None),
            resolved => resolved,
        }
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.schema_on_disk(&name)?.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.schema_on_disk(name)?.deregister_table(name)
    }

    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        Ok(self.table_exist(name).then_some(TableType::Base))
    }

    fn table_exist(&self, name: &str) -> bool {
        match block_on(
            self.catalog
                .table_exists(&base_table(&self.namespace, name)),
        ) {
            Ok(exists) => exists,
            Err(error) => !is_absent(&error),
        }
    }
}

fn names_nothing(error: &DataFusionError) -> bool {
    let DataFusionError::External(source) = error else {
        return false;
    };
    source
        .downcast_ref::<iceberg::Error>()
        .is_some_and(is_absent)
}
