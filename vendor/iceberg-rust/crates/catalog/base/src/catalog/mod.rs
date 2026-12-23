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

//! Catalog API for Apache Iceberg

mod commit_freshness;
pub mod lock;
pub mod memory;
mod table_metadata_cache;

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::future::Future;
use std::mem::take;
use std::sync::Arc;

use async_trait::async_trait;
pub use commit_freshness::{CommitPointers, FreshLoad, fresh_load, wants_fresh_table};
pub use lock::{InMemoryLockManager, LockConfig, LockManager, LockManagers};
pub use memory::MemoryCatalog;
#[cfg(any(test, feature = "test-support"))]
use mockall::automock;
use repark_iceberg_error::{Error, ErrorKind, Result};
pub use repark_iceberg_format::catalog::MetadataLocation;
pub use repark_iceberg_format::catalog::creation::*;
pub use repark_iceberg_format::catalog::ident::*;
pub use repark_iceberg_format::catalog::update::*;
use repark_iceberg_io::StorageFactory;
pub use repark_iceberg_read::cache_scope::CacheScope;
use repark_iceberg_scan::table::Table;
pub use table_metadata_cache::{
    TableMetadataCache, TableMetadataCacheStats, load_or_fetch_table_metadata,
};
use typed_builder::TypedBuilder;

use crate::view::{View, ViewCommit};

/// The catalog API for Iceberg Rust.
#[async_trait]
#[cfg_attr(any(test, feature = "test-support"), automock)]
pub trait Catalog: Debug + Sync + Send {
    /// List namespaces inside the catalog.
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>)
    -> Result<Vec<NamespaceIdent>>;

    /// Create a new namespace inside the catalog.
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace>;

    /// Get a namespace information from the catalog.
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace>;

    /// Check if namespace exists in catalog.
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool>;

    /// Update a namespace inside the catalog.
    ///
    /// # Behavior
    ///
    /// The properties must be the full set of namespace.
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()>;

    /// Partial namespace-property update: apply `removals`, then `updates`. Mirrors Java REST
    /// `updateNamespaceMetadata`, the union of `SupportsNamespaces.setProperties` and
    /// `removeProperties`. Removing an absent key is a no-op.
    async fn update_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        removals: HashSet<String>,
        updates: HashMap<String, String>,
    ) -> Result<()> {
        let overlap: Vec<&String> = removals
            .iter()
            .filter(|key| updates.contains_key(*key))
            .collect();
        if !overlap.is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid namespace property update: keys cannot be both removed and updated: {overlap:?}"
                ),
            ));
        }

        let mut properties = self.get_namespace(namespace).await?.properties().clone();
        for key in &removals {
            properties.remove(key);
        }
        properties.extend(updates);

        self.update_namespace(namespace, properties).await
    }

    /// Set (add or overwrite) namespace properties.
    ///
    /// Mirrors Java `SupportsNamespaces.setProperties(Namespace, Map)`. Thin wrapper
    /// over [`Catalog::update_namespace_properties`] with no removals.
    async fn set_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        updates: HashMap<String, String>,
    ) -> Result<()> {
        self.update_namespace_properties(namespace, HashSet::new(), updates)
            .await
    }

    /// Remove namespace properties.
    ///
    /// Mirrors Java `SupportsNamespaces.removeProperties(Namespace, Set)`. Thin
    /// wrapper over [`Catalog::update_namespace_properties`] with no updates;
    /// removing an absent key is a no-op.
    async fn remove_namespace_properties(
        &self,
        namespace: &NamespaceIdent,
        removals: HashSet<String>,
    ) -> Result<()> {
        self.update_namespace_properties(namespace, removals, HashMap::new())
            .await
    }

    /// Drop a namespace from the catalog, or returns error if it doesn't exist.
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()>;

    /// List tables from namespace.
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>>;

    /// Create a new table inside the namespace.
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table>;

    /// Load table from the catalog.
    async fn load_table(&self, table: &TableIdent) -> Result<Table>;

    /// Drop a table from the catalog, or returns error if it doesn't exist.
    async fn drop_table(&self, table: &TableIdent) -> Result<()>;

    /// Check if a table exists in the catalog.
    async fn table_exists(&self, table: &TableIdent) -> Result<bool>;

    /// Rename a table in the catalog.
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()>;

    /// Register an existing table to the catalog.
    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table>;

    /// Update a table to the catalog.
    async fn update_table(&self, commit: TableCommit) -> Result<Table>;

    /// Publish a fully staged **create** table. Default: [`Catalog::register_table`]. # Notes
    /// Publishing is all-or-nothing.
    async fn publish_create_table(
        &self,
        table: repark_iceberg_scan::table::Table,
    ) -> Result<repark_iceberg_scan::table::Table> {
        let location = table.metadata_location_result()?.to_string();
        self.register_table(table.identifier(), location).await
    }

    /// Atomically publish a fully staged **replace** table (swap metadata pointer).
    ///
    /// `expected_base_metadata_location` is the catalog pointer observed when the staged
    /// transaction began (optimistic concurrency). Default: [`ErrorKind::FeatureUnsupported`].
    /// [`crate::memory::MemoryCatalog`] implements the CAS under one lock.
    async fn publish_replace_table(
        &self,
        _table: repark_iceberg_scan::table::Table,
        _expected_base_metadata_location: Option<String>,
    ) -> Result<repark_iceberg_scan::table::Table> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "publish_replace_table is not supported by this catalog",
        ))
    }

    /// List views from a namespace.
    ///
    /// Mirrors Java `ViewCatalog.listViews`. The default implementation returns
    /// [`ErrorKind::FeatureUnsupported`] so that catalogs without view support need not
    /// implement the view surface.
    async fn list_views(&self, _namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        Err(views_unsupported())
    }

    /// Create a new view inside the namespace.
    ///
    /// Mirrors Java `ViewCatalog.buildView(...).create()`.
    async fn create_view(
        &self,
        _namespace: &NamespaceIdent,
        _creation: ViewCreation,
    ) -> Result<View> {
        Err(views_unsupported())
    }

    /// Load a view from the catalog.
    ///
    /// Mirrors Java `ViewCatalog.loadView`.
    async fn load_view(&self, _view: &TableIdent) -> Result<View> {
        Err(views_unsupported())
    }

    /// Drop a view from the catalog, or returns an error if it doesn't exist.
    ///
    /// Mirrors Java `ViewCatalog.dropView`.
    async fn drop_view(&self, _view: &TableIdent) -> Result<()> {
        Err(views_unsupported())
    }

    /// Check if a view exists in the catalog.
    ///
    /// Mirrors Java `ViewCatalog.viewExists`.
    async fn view_exists(&self, _view: &TableIdent) -> Result<bool> {
        Err(views_unsupported())
    }

    /// Rename a view in the catalog.
    ///
    /// Mirrors Java `ViewCatalog.renameView`.
    async fn rename_view(&self, _src: &TableIdent, _dest: &TableIdent) -> Result<()> {
        Err(views_unsupported())
    }

    /// Update a view in the catalog.
    ///
    /// Mirrors Java `BaseViewOperations.commit(base, metadata)`. The [`ViewCommit`] carries the
    /// requirement set and the metadata updates.
    async fn update_view(&self, _commit: ViewCommit) -> Result<View> {
        Err(views_unsupported())
    }

    /// The catalog's name.
    ///
    /// Mirrors Java `Catalog.name()`, also a default method. This default returns the
    /// [`UNNAMED_CATALOG`] sentinel. Every in-tree catalog overrides it with the name from
    /// [`CatalogBuilder::load`].
    fn name(&self) -> &str {
        UNNAMED_CATALOG
    }

    /// The catalog's configuration properties.
    ///
    /// This is a convenience accessor, not a Java `Catalog`-interface method. Java declares
    /// `properties()` only on `RESTCatalog`. The default returns an empty map. A catalog that
    /// keeps its load-time properties overrides it.
    fn properties(&self) -> &HashMap<String, String> {
        static EMPTY: std::sync::OnceLock<HashMap<String, String>> = std::sync::OnceLock::new();
        EMPTY.get_or_init(HashMap::new)
    }

    /// Invalidate any cached metadata held for `table`.
    ///
    /// Mirrors Java `Catalog.invalidateTable`, also a no-op default. A catalog that caches
    /// table metadata overrides this to evict its entry.
    async fn invalidate_table(&self, _table: &TableIdent) -> Result<()> {
        Ok(())
    }

    /// Invalidate any cached metadata held for `view`.
    ///
    /// Mirrors Java `ViewCatalog.invalidateView`, also a no-op default. A catalog that caches
    /// view metadata overrides this to evict its entry.
    async fn invalidate_view(&self, _view: &TableIdent) -> Result<()> {
        Ok(())
    }
}

/// The sentinel name that the default [`Catalog::name`] returns for a catalog with no name.
/// Only an implementor that does not override `name()` observes it.
pub const UNNAMED_CATALOG: &str = "unnamed";

/// The error returned by the default (no-op) view methods on the [`Catalog`] trait. A catalog
/// that does not support views inherits these defaults; one that does overrides every view
/// method.
fn views_unsupported() -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        "This catalog does not support views",
    )
}

/// Common interface for all catalog builders.
pub trait CatalogBuilder: Default + Debug + Send + Sync {
    /// The catalog type that this builder creates.
    type C: Catalog;

    /// Set a custom `StorageFactory` for storage operations.
    ///
    /// The catalog builds every FileIO instance from `storage_factory` instead of from the
    /// default factory.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use iceberg::CatalogBuilder;
    /// use iceberg::io::StorageFactory;
    /// use iceberg_storage_opendal::OpenDalStorageFactory;
    /// use std::sync::Arc;
    ///
    /// let catalog = MyCatalogBuilder::default()
    ///     .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
    ///         configured_scheme: "s3a".to_string(),
    ///         customized_credential_load: None,
    ///     }))
    ///     .load("my_catalog", props)
    ///     .await?;
    /// ```
    fn with_storage_factory(self, storage_factory: Arc<dyn StorageFactory>) -> Self;

    /// Create a new catalog instance.
    fn load(
        self,
        name: impl Into<String>,
        props: HashMap<String, String>,
    ) -> impl Future<Output = Result<Self::C>> + Send;
}

/// Namespace represents a namespace in the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    name: NamespaceIdent,
    properties: HashMap<String, String>,
}

impl Namespace {
    /// Create a new namespace.
    pub fn new(name: NamespaceIdent) -> Self {
        Self::with_properties(name, HashMap::default())
    }

    /// Create a new namespace with properties.
    pub fn with_properties(name: NamespaceIdent, properties: HashMap<String, String>) -> Self {
        Self { name, properties }
    }

    /// Get the name of the namespace.
    pub fn name(&self) -> &NamespaceIdent {
        &self.name
    }

    /// Get the properties of the namespace.
    pub fn properties(&self) -> &HashMap<String, String> {
        &self.properties
    }
}

/// TableCommit represents the commit of a table in the catalog.
///
/// The builder is marked as private since it's dangerous and error-prone to construct
/// [`TableCommit`] directly.
/// Users are supposed to use [`crate::transaction::Transaction`] to update table.
#[derive(Debug, TypedBuilder)]
#[builder(build_method(vis = "pub"))]
pub struct TableCommit {
    /// The table ident.
    ident: TableIdent,
    /// The requirements of the table.
    ///
    /// Commit will fail if the requirements are not met.
    requirements: Vec<TableRequirement>,
    /// The updates of the table.
    updates: Vec<TableUpdate>,
    /// The metadata location of the base the commit was built against. Mirrors the `base` argument
    /// of Java `BaseMetastoreTableOperations.commit`. A catalog with no transactional store
    /// compares the location it holds for the table against this value.
    #[builder(default)]
    base_metadata_location: Option<String>,
    /// Optional pre-loaded base table for metastore catalogs (Glue / S3 Tables) that can skip a
    /// second full TableMetadata object-store read when the service pointer still matches
    /// [`Self::base_metadata_location`]. Optimistic concurrency still goes through the service
    /// version token / location CAS. Catalogs that ignore this field keep their existing load path.
    #[builder(default)]
    base_table: Option<Table>,
}

/// How a metastore catalog should obtain the base table for [`Catalog::update_table`].
///
/// Used by Glue / S3 Tables to avoid re-reading TableMetadata from object storage when the
/// service pointer still matches the commit base and a pre-loaded base table is available.
/// OCC is preserved: a mismatched pointer is a retryable conflict, and the version-token CAS
/// still guards the final pointer flip.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitBaseLoadPlan {
    /// Service pointer matches the commit base and a provided base table is usable — skip the
    /// object-store metadata JSON parse.
    ReuseProvided,
    /// Commit base location is known and does not match the service pointer — concurrent
    /// modification; return a retryable [`ErrorKind::CatalogCommitConflicts`].
    Conflict,
    /// Must load full table metadata (no base location on the commit, or no usable provided base).
    FullLoad,
}

/// Plan whether a metastore catalog can reuse a pre-loaded base table for apply. # Notes A commit
/// base that differs from the service pointer is always [`CommitBaseLoadPlan::Conflict`], even when
/// the provided table matches the service. Reuse compares locations only, and assumes the metadata
/// at a path never changes.
pub fn plan_commit_base_load(
    service_metadata_location: &str,
    base_metadata_location: Option<&str>,
    provided_base_metadata_location: Option<&str>,
) -> CommitBaseLoadPlan {
    match base_metadata_location {
        Some(base) if base != service_metadata_location => CommitBaseLoadPlan::Conflict,
        Some(_) if provided_base_metadata_location == Some(service_metadata_location) => {
            CommitBaseLoadPlan::ReuseProvided
        }
        _ => CommitBaseLoadPlan::FullLoad,
    }
}

/// Retryable conflict when a metastore commit base no longer matches the service pointer.
///
/// Glue and S3 Tables return this from `resolve_commit_base` on
/// [`CommitBaseLoadPlan::Conflict`]. The error must stay [`ErrorKind::CatalogCommitConflicts`]
/// and retryable, so [`crate::transaction::Transaction::commit`] reloads and retries. A
/// non-retryable error permanently fails concurrent writers.
pub fn commit_base_conflict_error(
    table_ident: &TableIdent,
    expected_base_metadata_location: Option<&str>,
    service_metadata_location: &str,
) -> Error {
    Error::new(
        ErrorKind::CatalogCommitConflicts,
        format!(
            "Cannot commit table {table_ident}: concurrent modification \
             (expected base metadata location {}, found {service_metadata_location})",
            expected_base_metadata_location.unwrap_or("<none>")
        ),
    )
    .with_retryable(true)
}

impl TableCommit {
    /// Return the table identifier.
    pub fn identifier(&self) -> &TableIdent {
        &self.ident
    }

    /// Return the metadata location of the base the commit was built against, if known.
    ///
    /// See [`TableCommit::base_metadata_location`] for the optimistic-concurrency contract this
    /// supports.
    pub fn base_metadata_location(&self) -> Option<&str> {
        self.base_metadata_location.as_deref()
    }

    /// Return the optional pre-loaded base table, if the commit carried one.
    ///
    /// See [`TableCommit::base_table`] for when metastore catalogs may reuse it.
    pub fn base_table(&self) -> Option<&Table> {
        self.base_table.as_ref()
    }

    /// Take the optional pre-loaded base table (catalog update paths).
    pub fn take_base_table(&mut self) -> Option<Table> {
        take(&mut self.base_table)
    }

    /// Take all requirements.
    pub fn take_requirements(&mut self) -> Vec<TableRequirement> {
        take(&mut self.requirements)
    }

    /// Take all updates.
    pub fn take_updates(&mut self) -> Vec<TableUpdate> {
        take(&mut self.updates)
    }

    /// Check the requirements, apply the updates, and return the new [`Table`].
    /// [`Catalog::update_table`] calls this.
    pub fn apply(self, table: Table) -> Result<Table> {
        // check requirements
        for requirement in self.requirements {
            requirement.check(Some(table.metadata()))?;
        }

        // get current metadata location
        let current_metadata_location = table.metadata_location_result()?;

        // apply updates to metadata builder
        let mut metadata_builder = table
            .metadata()
            .clone()
            .into_builder(Some(current_metadata_location.to_string()));
        for update in self.updates {
            metadata_builder = update.apply(metadata_builder)?;
        }

        // Bump the version of metadata
        let new_metadata = metadata_builder.build()?.metadata;
        let new_metadata_location = MetadataLocation::from_file_path(current_metadata_location)?
            .with_next_version()
            .rebased(&new_metadata)?
            .to_string();
        Ok(table
            .with_metadata(Arc::new(new_metadata))
            .with_metadata_location(new_metadata_location))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::File;
    use std::io::BufReader;

    use repark_iceberg_format::catalog::{
        NamespaceIdent, TableCreation, TableIdent, TableRequirement, TableUpdate,
    };
    use repark_iceberg_format::spec::TableMetadata;
    use repark_iceberg_io::FileIO;
    use repark_iceberg_scan::table::Table;

    use super::{Catalog, CommitBaseLoadPlan, UNNAMED_CATALOG, plan_commit_base_load};
    use crate::catalog::TableCommit;

    #[test]
    fn test_table_commit() {
        let table = {
            let file = File::open(format!(
                "{}/testdata/table_metadata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "TableMetadataV2Valid.json"
            ))
            .unwrap();
            let reader = BufReader::new(file);
            let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

            Table::builder()
                .metadata(resp)
                .metadata_location("s3://bucket/test/location/metadata/00000-8a62c37d-4573-4021-952a-c0baef7d21d0.metadata.json".to_string())
                .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
                .file_io(FileIO::new_with_memory())
                .build()
                .unwrap()
        };

        let updates = vec![
            TableUpdate::SetLocation {
                location: "s3://bucket/test/new_location/data".to_string(),
            },
            TableUpdate::SetProperties {
                updates: vec![
                    ("prop1".to_string(), "v1".to_string()),
                    ("prop2".to_string(), "v2".to_string()),
                ]
                .into_iter()
                .collect(),
            },
        ];

        let requirements = vec![TableRequirement::UuidMatch {
            uuid: table.metadata().table_uuid,
        }];

        let table_commit = TableCommit::builder()
            .ident(table.identifier().to_owned())
            .updates(updates)
            .requirements(requirements)
            .build();

        let updated_table = table_commit.apply(table).unwrap();

        assert_eq!(
            updated_table.metadata().properties.get("prop1").unwrap(),
            "v1"
        );
        assert_eq!(
            updated_table.metadata().properties.get("prop2").unwrap(),
            "v2"
        );

        // metadata version should be bumped
        assert!(
            updated_table
                .metadata_location()
                .unwrap()
                .starts_with("s3://bucket/test/new_location/data/metadata/00001-")
        );

        assert_eq!(
            updated_table.metadata().location,
            "s3://bucket/test/new_location/data",
        );
    }

    /// Pin the commit base-load plan. A regression either double-loads metadata on the hot
    /// path, or silences concurrent-writer detection.
    #[test]
    fn test_plan_commit_base_load() {
        let service = "s3://b/m/v1.json";
        assert_eq!(
            plan_commit_base_load(service, Some(service), Some(service)),
            CommitBaseLoadPlan::ReuseProvided
        );
        assert_eq!(
            plan_commit_base_load(service, Some("s3://b/m/other.json"), Some(service)),
            CommitBaseLoadPlan::Conflict
        );
        assert_eq!(
            plan_commit_base_load(service, Some(service), None),
            CommitBaseLoadPlan::FullLoad
        );
        assert_eq!(
            plan_commit_base_load(service, None, Some(service)),
            CommitBaseLoadPlan::FullLoad
        );
        assert_eq!(
            plan_commit_base_load(service, Some(service), Some("s3://b/m/stale.json")),
            CommitBaseLoadPlan::FullLoad
        );
        // The commit base is stale (L0) and the provided table points at the current pointer
        // (L1). This must Conflict. A Reuse here applies L0-planned updates to L1 content.
        let service_l1 = "s3://b/m/v2.json";
        assert_eq!(
            plan_commit_base_load(service_l1, Some(service), Some(service_l1)),
            CommitBaseLoadPlan::Conflict,
            "stale base_metadata_location must win over a provided table at the current pointer"
        );
        // Empty-string locations still compare by equality alone.
        assert_eq!(
            plan_commit_base_load("", Some(""), Some("")),
            CommitBaseLoadPlan::ReuseProvided
        );
        assert_eq!(
            plan_commit_base_load(service, Some(""), Some(service)),
            CommitBaseLoadPlan::Conflict
        );
    }

    /// Pin: early base-pointer conflict is CatalogCommitConflicts + retryable so Transaction
    /// re-bases. A regression that drops retryable permanently fails concurrent writers.
    #[test]
    fn test_commit_base_conflict_error_is_retryable_conflict() {
        let ident = TableIdent::from_strs(["ns", "t"]).expect("ident");
        let err =
            super::commit_base_conflict_error(&ident, Some("s3://b/m/v1.json"), "s3://b/m/v2.json");
        assert_eq!(
            err.kind(),
            repark_iceberg_error::ErrorKind::CatalogCommitConflicts
        );
        assert!(err.retryable(), "base-pointer conflict must be retryable");
        let msg = err.message();
        assert!(
            msg.contains("s3://b/m/v1.json") && msg.contains("s3://b/m/v2.json"),
            "message must carry expected and found locations: {msg}"
        );
    }

    /// Pin: planner Conflict cell composes with the retryable error helper used by Glue/S3 Tables.
    #[test]
    fn test_plan_conflict_composes_to_retryable_error() {
        let service = "s3://b/m/v2.json";
        let base = "s3://b/m/v1.json";
        assert_eq!(
            plan_commit_base_load(service, Some(base), Some(service)),
            CommitBaseLoadPlan::Conflict
        );
        let ident = TableIdent::from_strs(["db", "tbl"]).expect("ident");
        let err = super::commit_base_conflict_error(&ident, Some(base), service);
        assert_eq!(
            err.kind(),
            repark_iceberg_error::ErrorKind::CatalogCommitConflicts
        );
        assert!(err.retryable());
    }

    /// Pin: `take_base_table` is oneshot — a second take cannot accidentally reuse a stolen base.
    #[test]
    fn test_table_commit_take_base_table_is_oneshot() {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2Valid.json"
        ))
        .expect("open fixture");
        let metadata =
            serde_json::from_reader::<_, TableMetadata>(BufReader::new(file)).expect("parse");
        let table = Table::builder()
            .metadata(metadata)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).expect("ident"))
            .file_io(FileIO::new_with_memory())
            .build()
            .expect("table");
        let loc = table.metadata_location().map(str::to_string);
        let mut commit = TableCommit::builder()
            .ident(table.identifier().clone())
            .updates(vec![])
            .requirements(vec![])
            .base_metadata_location(loc)
            .base_table(Some(table))
            .build();
        assert!(commit.base_table().is_some());
        assert!(commit.take_base_table().is_some());
        assert!(
            commit.base_table().is_none() && commit.take_base_table().is_none(),
            "second take must be None"
        );
    }

    /// A [`Catalog`] that overrides no default method, so the tests exercise the trait
    /// defaults. The table and namespace methods return a typed error instead of a panic.
    #[derive(Debug)]
    struct BareCatalog;

    fn bare_unsupported() -> repark_iceberg_error::Error {
        repark_iceberg_error::Error::new(
            repark_iceberg_error::ErrorKind::FeatureUnsupported,
            "bare test catalog",
        )
    }

    #[async_trait::async_trait]
    impl super::Catalog for BareCatalog {
        async fn list_namespaces(
            &self,
            _parent: Option<&NamespaceIdent>,
        ) -> repark_iceberg_error::Result<Vec<NamespaceIdent>> {
            Err(bare_unsupported())
        }
        async fn create_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> repark_iceberg_error::Result<super::Namespace> {
            Err(bare_unsupported())
        }
        async fn get_namespace(
            &self,
            _namespace: &NamespaceIdent,
        ) -> repark_iceberg_error::Result<super::Namespace> {
            Err(bare_unsupported())
        }
        async fn namespace_exists(
            &self,
            _namespace: &NamespaceIdent,
        ) -> repark_iceberg_error::Result<bool> {
            Err(bare_unsupported())
        }
        async fn update_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> repark_iceberg_error::Result<()> {
            Err(bare_unsupported())
        }
        async fn drop_namespace(
            &self,
            _namespace: &NamespaceIdent,
        ) -> repark_iceberg_error::Result<()> {
            Err(bare_unsupported())
        }
        async fn list_tables(
            &self,
            _namespace: &NamespaceIdent,
        ) -> repark_iceberg_error::Result<Vec<TableIdent>> {
            Err(bare_unsupported())
        }
        async fn create_table(
            &self,
            _namespace: &NamespaceIdent,
            _creation: TableCreation,
        ) -> repark_iceberg_error::Result<Table> {
            Err(bare_unsupported())
        }
        async fn load_table(&self, _table: &TableIdent) -> repark_iceberg_error::Result<Table> {
            Err(bare_unsupported())
        }
        async fn drop_table(&self, _table: &TableIdent) -> repark_iceberg_error::Result<()> {
            Err(bare_unsupported())
        }
        async fn table_exists(&self, _table: &TableIdent) -> repark_iceberg_error::Result<bool> {
            Err(bare_unsupported())
        }
        async fn rename_table(
            &self,
            _src: &TableIdent,
            _dest: &TableIdent,
        ) -> repark_iceberg_error::Result<()> {
            Err(bare_unsupported())
        }
        async fn register_table(
            &self,
            _table: &TableIdent,
            _metadata_location: String,
        ) -> repark_iceberg_error::Result<Table> {
            Err(bare_unsupported())
        }
        async fn update_table(&self, _commit: TableCommit) -> repark_iceberg_error::Result<Table> {
            Err(bare_unsupported())
        }
    }

    #[test]
    fn test_bare_catalog_name_default_is_sentinel() {
        // A catalog that does not override `name()` gets the trait default.
        assert_eq!(BareCatalog.name(), UNNAMED_CATALOG);
    }

    #[test]
    fn test_bare_catalog_properties_default_is_empty() {
        // `properties()` is a convenience default. Java declares it only on RESTCatalog.
        assert!(BareCatalog.properties().is_empty());
    }

    #[tokio::test]
    async fn test_bare_catalog_invalidate_defaults_are_noops() {
        let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "t".to_string());
        // Both mirror Java's no-op defaults. They never error.
        BareCatalog
            .invalidate_table(&ident)
            .await
            .expect("default invalidate_table is a no-op");
        BareCatalog
            .invalidate_view(&ident)
            .await
            .expect("default invalidate_view is a no-op");
    }
}
