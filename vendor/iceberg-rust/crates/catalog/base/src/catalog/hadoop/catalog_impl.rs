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

use async_trait::async_trait;
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::spec::{TableMetadata, TableMetadataBuilder};
use repark_iceberg_io::location::NAMESPACE_LOCATION_URI_PROPERTY;
use repark_iceberg_scan::table::Table;

use super::drop::{finish_drops_in_namespace, remove_table};
use super::layout::{first_file, io_failure, path_text, remove_empty_tree, same_path};
use super::{HadoopCatalog, NAMESPACE_LOCATION, no_such_namespace};
use crate::catalog::{
    Catalog, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent, ViewCreation,
};
use crate::view::{View, ViewCommit};

const OWNER: &str = "owner";

impl HadoopCatalog {
    pub(super) async fn refuse_view_name(&self, ident: &TableIdent) -> Result<()> {
        if self.view_exists(ident).await? {
            return Err(Error::new(
                ErrorKind::ViewAlreadyExists,
                format!("Cannot create table {ident:?}. View with same name already exists."),
            ));
        }
        Ok(())
    }

    async fn refuse_table_name(&self, ident: &TableIdent) -> Result<()> {
        if self.find(ident).await?.is_some() {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Cannot create view {ident:?}. Table with same name already exists."),
            ));
        }
        Ok(())
    }

    fn refuse_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        properties: &HashMap<String, String>,
    ) -> Result<()> {
        let expected = self.layout.namespace_path(namespace)?;
        let kept = properties.iter().all(|(key, value)| match key.as_str() {
            OWNER => true,
            NAMESPACE_LOCATION | NAMESPACE_LOCATION_URI_PROPERTY => same_path(&expected, value),
            _ => false,
        });
        if kept {
            return Ok(());
        }
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "Cannot create namespace {}: metadata is not supported",
                namespace.join(".")
            ),
        ))
    }

    async fn open_view_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.require_namespace(namespace)?;
        for depth in 1..=namespace.len() {
            let level = NamespaceIdent::from_strs(namespace.as_ref().iter().take(depth))?;
            if !self.views.namespace_exists(&level).await? {
                self.views.create_namespace(&level, HashMap::new()).await?;
            }
        }
        Ok(())
    }

    async fn holds_views(&self, namespace: &NamespaceIdent) -> Result<bool> {
        Ok(self.views.namespace_exists(namespace).await?
            && self.layout.holds_namespace(namespace)?)
    }
}

#[async_trait]
impl Catalog for HadoopCatalog {
    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "hadoop"
    }

    fn properties(&self) -> &HashMap<String, String> {
        &self.properties
    }

    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        if let Some(parent) = parent {
            self.require_namespace(parent)?;
        }
        self.layout.namespaces_under(parent)
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.refuse_namespace_properties(namespace, &properties)?;
        let path = self.layout.namespace_path(namespace)?;
        if path.exists() {
            return Err(Error::new(
                ErrorKind::NamespaceAlreadyExists,
                format!("Cannot create namespace {namespace:?}. Namespace already exists."),
            ));
        }
        std::fs::create_dir_all(&path)
            .map_err(|error| io_failure("create directory", &path, &error))?;
        self.get_namespace(namespace).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.require_namespace(namespace)?;
        let location = path_text(&self.layout.namespace_path(namespace)?)?;
        Ok(Namespace::with_properties(
            namespace.clone(),
            HashMap::from([(NAMESPACE_LOCATION.to_string(), location)]),
        ))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.layout.holds_namespace(namespace)
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        self.require_namespace(namespace)?;
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "Cannot set namespace properties {} : setProperties is not supported",
                namespace.join(".")
            ),
        ))
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.require_namespace(namespace)?;
        let path = self.layout.namespace_path(namespace)?;
        let not_empty = |detail: String| {
            Error::new(
                ErrorKind::NamespaceNotEmpty,
                format!("Namespace {} is not empty.{detail}", namespace.join(".")),
            )
        };
        if !self.layout.tables_in(namespace)?.is_empty()
            || !self.layout.namespaces_under(Some(namespace))?.is_empty()
            || !self.list_views(namespace).await?.is_empty()
        {
            return Err(not_empty(String::new()));
        }
        finish_drops_in_namespace(self.layout.root(), &path);
        if let Some(file) = first_file(&path)? {
            return Err(not_empty(format!(
                " It holds {}, which belongs to no table. Remove what is left under {} first",
                file.display(),
                path.display()
            )));
        }
        if !remove_empty_tree(&path)? {
            return Err(not_empty(String::new()));
        }
        if self.views.namespace_exists(namespace).await? {
            self.views.drop_namespace(namespace).await?;
        }
        Ok(())
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.require_namespace(namespace)?;
        self.layout.tables_in(namespace)
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        let ident = TableIdent::new(namespace.clone(), creation.name.clone());
        self.require_namespace(namespace)?;
        let location = match creation.location {
            Some(location) => location,
            None => path_text(&self.layout.table_path(&ident)?)?,
        };
        let creation = TableCreation {
            location: Some(location),
            ..creation
        };
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        self.refuse_custom_location(&ident, &metadata)?;
        self.commit_first_version(&ident, metadata.into(), false)
            .await
    }

    async fn load_table(&self, ident: &TableIdent) -> Result<Table> {
        Ok(self.existing(ident).await?.table)
    }

    async fn drop_table(&self, ident: &TableIdent) -> Result<()> {
        let found = self.existing(ident).await?;
        remove_table(&self.layout, ident)?;
        self.forget(&found.version.location).await;
        Ok(())
    }

    async fn table_exists(&self, ident: &TableIdent) -> Result<bool> {
        if !self.layout.holds_namespace(ident.namespace())? {
            return Err(no_such_namespace(ident.namespace()));
        }
        Ok(self.current(ident).await?.is_some())
    }

    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> Result<()> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Cannot rename Hadoop tables",
        ))
    }

    async fn register_table(&self, ident: &TableIdent, metadata_location: String) -> Result<Table> {
        let metadata = TableMetadata::read_from(&self.file_io, &metadata_location).await?;
        self.commit_first_version(ident, metadata.into(), false)
            .await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        self.commit_update(commit).await
    }

    async fn publish_create_table(&self, table: Table) -> Result<Table> {
        let staged_location = table.metadata_location_result()?.to_string();
        self.refuse_custom_location(table.identifier(), table.metadata())?;
        let published = self
            .commit_first_version(table.identifier(), table.metadata_ref(), true)
            .await?;
        self.discard_staged(&staged_location).await;
        Ok(published)
    }

    async fn publish_replace_table(
        &self,
        table: Table,
        expected_base_metadata_location: Option<String>,
    ) -> Result<Table> {
        self.commit_replacement(&table, expected_base_metadata_location.as_deref())
            .await
    }

    async fn invalidate_table(&self, ident: &TableIdent) -> Result<()> {
        if let Ok(Some(found)) = self.find(ident).await {
            self.forget(&found.location).await;
        }
        Ok(())
    }

    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        if self.holds_views(namespace).await? {
            return self.views.list_views(namespace).await;
        }
        self.require_namespace(namespace)?;
        Ok(Vec::new())
    }

    async fn create_view(
        &self,
        namespace: &NamespaceIdent,
        creation: ViewCreation,
    ) -> Result<View> {
        self.open_view_namespace(namespace).await?;
        let ident = TableIdent::new(namespace.clone(), creation.name.clone());
        self.refuse_table_name(&ident).await?;
        self.views.create_view(namespace, creation).await
    }

    async fn load_view(&self, view: &TableIdent) -> Result<View> {
        self.open_view_namespace(view.namespace()).await?;
        self.views.load_view(view).await
    }

    async fn drop_view(&self, view: &TableIdent) -> Result<()> {
        self.open_view_namespace(view.namespace()).await?;
        self.views.drop_view(view).await
    }

    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        if self.holds_views(view.namespace()).await? {
            return self.views.view_exists(view).await;
        }
        self.require_namespace(view.namespace())?;
        Ok(false)
    }

    async fn rename_view(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.open_view_namespace(src.namespace()).await?;
        self.open_view_namespace(dest.namespace()).await?;
        self.refuse_table_name(dest).await?;
        self.views.rename_view(src, dest).await
    }

    async fn update_view(&self, commit: ViewCommit) -> Result<View> {
        self.open_view_namespace(commit.identifier().namespace())
            .await?;
        self.views.update_view(commit).await
    }
}
