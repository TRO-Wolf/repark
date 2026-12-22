use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

use iceberg::memory::MEMORY_CATALOG_METADATA_NAMING;
use repark_common::{Error, Result};
use repark_iceberg::catalog::is_local_warehouse;
use repark_iceberg::catalog::session_tables::live_session_catalog_provider;

use crate::catalog_config::{CatalogKind, CatalogSpec, WAREHOUSE_PROP};
use crate::catalog_state::{LocationPolicy, memory_warehouse_fallback_root};
use crate::session::ReparkSession;

impl ReparkSession {
    pub(super) async fn register_warehouse_catalog(&self, spec: &CatalogSpec) -> Result<()> {
        // Parsing guarantees a non-empty `warehouse` prop for the memory kind.
        let warehouse = spec
            .props
            .get(WAREHOUSE_PROP)
            .map(String::as_str)
            .unwrap_or_default();
        let props = spec
            .props
            .get_key_value(MEMORY_CATALOG_METADATA_NAMING)
            .map(|(key, value)| (key.clone(), value.clone()))
            .into_iter()
            .collect();
        if spec.kind == CatalogKind::Hadoop && is_local_warehouse(warehouse) {
            return self
                .register_hadoop_catalog(&spec.name, warehouse, props)
                .await;
        }
        self.register_memory_catalog_with_props(&spec.name, warehouse, props)
            .await
    }

    pub(crate) async fn register_memory_catalog_with_props(
        &self,
        name: &str,
        warehouse: &str,
        props: HashMap<String, String>,
    ) -> Result<()> {
        if self.warehouse_catalog_is_registered(name) {
            return Err(Error::DataFusion(format!(
                "catalog '{name}' is already registered — re-registering an in-memory catalog \
                 would orphan its tables (their metadata lives in the replaced handle)"
            )));
        }
        let catalog = self.memory_catalog_handle(warehouse, props).await?;
        let root = memory_warehouse_fallback_root(warehouse);
        self.register_iceberg_catalog_with_policy(
            name,
            catalog,
            LocationPolicy::TempFallbackAllowed { root: root.clone() },
        )
        .await?;
        let mut catalogs = RwLock::write(&self.catalogs).unwrap_or_else(PoisonError::into_inner);
        catalogs.note_local_warehouse_root(warehouse.to_string());
        catalogs.set_warehouse_layout_root(name, root);
        Ok(())
    }

    async fn register_hadoop_catalog(
        &self,
        name: &str,
        warehouse: &str,
        props: HashMap<String, String>,
    ) -> Result<()> {
        let duplicate = || Error::DataFusion(format!("catalog '{name}' is already registered"));
        if self.warehouse_catalog_is_registered(name) {
            return Err(duplicate());
        }
        let root = memory_warehouse_fallback_root(warehouse);
        let catalog = self.hadoop_catalog_handle(warehouse, &root, &props).await?;
        let (catalog, provider) =
            live_session_catalog_provider(self.context(), name, Arc::clone(&catalog));
        let mut catalogs = RwLock::write(&self.catalogs).unwrap_or_else(PoisonError::into_inner);
        if catalogs.is_registered(name) {
            return Err(duplicate());
        }
        self.context().register_catalog(name, provider);
        catalogs.insert(
            name.to_string(),
            catalog,
            LocationPolicy::TempFallbackAllowed { root: root.clone() },
        );
        catalogs.note_local_warehouse_root(warehouse.to_string());
        catalogs.set_warehouse_layout_root(name, root);
        catalogs.set_path_based(name);
        Ok(())
    }

    fn warehouse_catalog_is_registered(&self, name: &str) -> bool {
        self.catalogs
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_registered(name)
    }
}
