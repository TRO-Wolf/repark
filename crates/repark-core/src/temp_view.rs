//! Temp-view name resolution is centralized here because DataFusion has no session-local namespace.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::exec_err;
use datafusion::error::Result as DataFusionResult;
use datafusion::prelude::SessionContext;
use datafusion::sql::TableReference;
use futures::FutureExt;
use repark_common::{Error, Result};
use repark_iceberg::catalog::session_tables::{pin_temp_view, pinned_temp_view};

/// Where a session's temp views live: snapshotted once at builder `build` from the final config.
#[derive(Debug, Clone)]
pub(crate) struct TempViewHome {
    pub(crate) catalog: String,
    pub(crate) schema: String,
    /// The schema provider that sat under `catalog.schema` at build time.
    pub(crate) provider: Option<Arc<dyn SchemaProvider>>,
}

impl TempViewHome {
    pub(crate) fn registry(&self) -> Option<&TempViewRegistry> {
        self.provider.as_deref()?.downcast_ref::<TempViewRegistry>()
    }
}

#[derive(Debug, Default)]
pub(crate) struct TempViewRegistry {
    views: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
}

impl TempViewRegistry {
    fn over(built: &dyn SchemaProvider) -> Option<Self> {
        let mut views = HashMap::new();
        for name in built.table_names() {
            let provider = built.table(&name).now_or_never()?.ok()??;
            views.insert(name, provider);
        }
        Some(Self {
            views: RwLock::new(views),
        })
    }

    fn read(&self) -> RwLockReadGuard<'_, HashMap<String, Arc<dyn TableProvider>>> {
        self.views.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, HashMap<String, Arc<dyn TableProvider>>> {
        self.views.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn address(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    fn resolve(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        if let Some(pinned) = pinned_temp_view(self.address(), name) {
            return Some(pinned);
        }
        let found = self.read().get(name).cloned()?;
        Some(pin_temp_view(self.address(), name, found))
    }

    pub(crate) fn replace(
        &self,
        name: &str,
        provider: Arc<dyn TableProvider>,
    ) -> Option<Arc<dyn TableProvider>> {
        self.write().insert(name.to_string(), provider)
    }
}

#[async_trait]
impl SchemaProvider for TempViewRegistry {
    fn table_names(&self) -> Vec<String> {
        self.read().keys().cloned().collect()
    }

    async fn table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.resolve(name))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        let mut views = self.write();
        if views.contains_key(name.as_str()) {
            return exec_err!("The table {name} already exists");
        }
        Ok(views.insert(name, table))
    }

    fn deregister_table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.write().remove(name))
    }

    fn table_exist(&self, name: &str) -> bool {
        pinned_temp_view(self.address(), name).is_some() || self.read().contains_key(name)
    }
}

pub(crate) fn drop_cached_entries(
    context: &SessionContext,
    reference: &TableReference,
) -> DataFusionResult<()> {
    let manager = &context.runtime_env().cache_manager;
    let reference = Some(reference.clone());
    if let Some(cache) = manager.get_list_files_cache() {
        cache.drop_table_entries(&reference)?;
    }
    if let Some(cache) = manager.get_file_statistic_cache() {
        cache.drop_table_entries(&reference)?;
    }
    Ok(())
}

fn seated_registry(
    catalog: &Arc<dyn CatalogProvider>,
    schema_name: &str,
) -> Option<Arc<dyn SchemaProvider>> {
    let built = catalog.schema(schema_name)?;
    let Some(registry) = TempViewRegistry::over(built.as_ref()) else {
        return Some(built);
    };
    let registry: Arc<dyn SchemaProvider> = Arc::new(registry);
    match catalog.register_schema(schema_name, Arc::clone(&registry)) {
        Ok(_) => Some(registry),
        Err(_) => Some(built),
    }
}

pub(crate) fn build_temp_view_home(context: &SessionContext) -> TempViewHome {
    let options = context.copied_config();
    let catalog_options = &options.options().catalog;
    let catalog_name = catalog_options.default_catalog.clone();
    let schema_name = catalog_options.default_schema.clone();
    let provider = context
        .catalog(&catalog_name)
        .and_then(|catalog| seated_registry(&catalog, &schema_name));
    TempViewHome {
        catalog: catalog_name,
        schema: schema_name,
        provider,
    }
}

/// Refuse when a catalog has replaced the provider captured as the session's temp-view home.
/// # Errors
/// [`Error::Analysis`] when the home schema is absent or is not the build-time provider.
pub(crate) fn assert_home_intact(context: &SessionContext, home: &TempViewHome) -> Result<()> {
    let live = context
        .catalog(&home.catalog)
        .and_then(|catalog| catalog.schema(&home.schema));
    match (&home.provider, &live) {
        (Some(built), Some(live)) if Arc::ptr_eq(built, live) => Ok(()),
        _ => Err(Error::Analysis(format!(
            "this session has no session-local temp-view home: '{}.{}' (the build-time \
             `datafusion.catalog.default_catalog` / `default_schema`) is not the session-local \
             schema the session was built with — a catalog was registered over it. A temporary \
             view is SESSION-LOCAL and is never created in a catalog or database, so the \
             temp-view API refuses rather than write that catalog. Build the session with a \
             `default_catalog` that no registered catalog shares a name with.",
            home.catalog, home.schema
        ))),
    }
}

/// Resolve an already-parsed segment without re-parsing quoted dots.
pub(crate) fn temp_view_ref_from_segment(
    home: &TempViewHome,
    segment: &str,
    quoted: bool,
) -> TableReference {
    let table = if quoted {
        segment.to_string()
    } else {
        segment.to_lowercase()
    };
    TableReference::full(home.catalog.clone(), home.schema.clone(), table)
}

pub(crate) fn temp_view_ref_from_segment_exact(
    home: &TempViewHome,
    segment: &str,
) -> TableReference {
    TableReference::full(
        home.catalog.clone(),
        home.schema.clone(),
        segment.to_string(),
    )
}

/// Resolve a caller's temp-view `name` against `home`.
/// # Errors
/// Fails with [`Error::Analysis`] when `name` is not a single-part or home-qualified ident.
pub(crate) fn temp_view_ref(home: &TempViewHome, name: &str) -> Result<TableReference> {
    let quoted = name.starts_with('"') || name.starts_with('`');
    match TableReference::parse_str(name) {
        TableReference::Bare { table } if quoted || !table.contains('.') => Ok(
            TableReference::full(home.catalog.clone(), home.schema.clone(), table),
        ),
        TableReference::Full {
            catalog,
            schema,
            table,
        } if *catalog == *home.catalog && *schema == *home.schema => Ok(TableReference::full(
            home.catalog.clone(),
            home.schema.clone(),
            table,
        )),
        _ => Err(Error::Analysis(format!(
            "temp view name '{name}' is qualified: a temporary view is SESSION-LOCAL and is \
             never created in a catalog or database — use a single-part name. (Writing a catalog \
             table is CREATE TABLE / CTAS, which goes through the pre-execute guards; the \
             temp-view API deliberately cannot.)"
        ))),
    }
}

pub(crate) fn legacy_temp_view_segment(name: &str) -> String {
    match name
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_lowercase(),
    }
}

#[cfg(test)]
mod tests;
