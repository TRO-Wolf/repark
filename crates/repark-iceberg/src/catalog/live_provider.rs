use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::internal_datafusion_err;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::TableType;
use futures::FutureExt;
use futures::executor::block_on;
use iceberg::inspect::MetadataTableType;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableIdent};
use iceberg_datafusion::IcebergCatalogProvider;

use super::iceberg_to_datafusion;
use super::provider::NamespaceScopedCatalog;
use super::session_tables::capturing_schema;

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

    pub fn wrap_schemas(&self, wrap: impl FnOnce() -> SchemaWrap) {
        let mut schemas = self.schemas.write().unwrap_or_else(PoisonError::into_inner);
        if schemas.wrap.is_none() {
            schemas.wrap = Some(wrap());
            schemas.asked.clear();
        }
    }

    pub(super) fn serves(&self, catalog: &Arc<dyn Catalog>) -> bool {
        Arc::ptr_eq(&self.catalog, catalog)
    }
}

impl CatalogProvider for LiveCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        match block_on(self.catalog.list_namespaces(None)) {
            Ok(namespaces) => namespaces
                .iter()
                .map(NamespaceIdent::to_url_string)
                .collect(),
            Err(error) => {
                tracing::warn!(?error, "could not list the namespaces of the catalog");
                Vec::new()
            }
        }
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let schemas = self.schemas.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(schema) = schemas.asked.get(name) {
            return Some(Arc::clone(schema));
        }
        drop(schemas);
        let namespace = NamespaceIdent::from_strs(name.split(NAMESPACE_SEPARATOR)).ok()?;
        let live: Arc<dyn SchemaProvider> = Arc::new(LiveSchemaProvider {
            catalog: Arc::clone(&self.catalog),
            namespace,
        });
        let mut schemas = self.schemas.write().unwrap_or_else(PoisonError::into_inner);
        let schema = match &schemas.wrap {
            Some(wrap) => wrap(name, live),
            None => live,
        };
        Some(Arc::clone(
            schemas.asked.entry(name.to_string()).or_insert(schema),
        ))
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        let mut schemas = self.schemas.write().unwrap_or_else(PoisonError::into_inner);
        Ok(schemas.asked.insert(name.to_string(), schema))
    }
}

#[derive(Debug)]
struct LiveSchemaProvider {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
}

impl LiveSchemaProvider {
    fn base_table(&self, name: &str) -> TableIdent {
        let base = name
            .rsplit_once('$')
            .filter(|(base, kind)| !base.is_empty() && MetadataTableType::try_from(*kind).is_ok())
            .map_or(name, |(base, _)| base);
        TableIdent::new(self.namespace.clone(), base.to_string())
    }

    fn schema_naming(&self, tables: Vec<TableIdent>) -> Result<Option<Arc<dyn SchemaProvider>>> {
        let scoped: Arc<dyn Catalog> = Arc::new(NamespaceScopedCatalog::naming(
            Arc::clone(&self.catalog),
            self.namespace.clone(),
            tables,
        ));
        let provider =
            IcebergCatalogProvider::try_new_with_namespace_scope(scoped, [self.namespace.clone()])
                .now_or_never()
                .ok_or_else(|| internal_datafusion_err!("naming one table waited for the catalog"))?
                .map_err(iceberg_to_datafusion)?
                .with_uuid_as_string(true);
        Ok(provider
            .schema(&self.namespace.to_url_string())
            .map(capturing_schema))
    }

    fn schema_on_disk(&self, name: &str) -> Result<Arc<dyn SchemaProvider>> {
        let mut tables = vec![self.base_table(name)];
        tables.retain(|_| self.table_exist(name));
        self.schema_naming(tables)?
            .ok_or_else(|| internal_datafusion_err!("no schema for {}", self.namespace))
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
        let Some(schema) = self.schema_naming(vec![self.base_table(name)])? else {
            return Ok(None);
        };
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
        match block_on(self.catalog.table_exists(&self.base_table(name))) {
            Ok(exists) => exists,
            Err(error) => !is_absent(&error),
        }
    }
}

fn is_absent(error: &iceberg::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound
    )
}

fn names_nothing(error: &DataFusionError) -> bool {
    let DataFusionError::External(source) = error else {
        return false;
    };
    source
        .downcast_ref::<iceberg::Error>()
        .is_some_and(is_absent)
}
