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

//! Table API for Apache Iceberg

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_expr::visitors::expression_evaluator::ExpressionEvaluator;
use repark_iceberg_expr::visitors::inclusive_projection::InclusiveProjection;
use repark_iceberg_expr::visitors::strict_metrics_evaluator::StrictMetricsEvaluator;
use repark_iceberg_expr::visitors::strict_projection::StrictProjection;
use repark_iceberg_format::catalog::TableIdent;
use repark_iceberg_format::expr::{Bind, Predicate};
use repark_iceberg_format::spec::{
    Schema, SchemaRef, SnapshotReference, TableMetadata, TableMetadataRef,
};
use repark_iceberg_io::{FileIO, WriteAttempt};
use repark_iceberg_read::arrow::{ArrowReaderBuilder, TableFooterCache};

use crate::inspect::MetadataTable;
use crate::object_cache::ObjectCache;
use crate::scan::{
    BatchScan, IncrementalAppendScanBuilder, IncrementalChangelogScanBuilder, TableScanBuilder,
};

/// Builder to create table scan.
pub struct TableBuilder {
    file_io: Option<FileIO>,
    metadata_location: Option<String>,
    metadata: Option<TableMetadataRef>,
    identifier: Option<TableIdent>,
    readonly: bool,
    disable_cache: bool,
    cache_size_bytes: Option<u64>,
    object_cache: Option<Arc<ObjectCache>>,
    footer_cache: Option<TableFooterCache>,
}

impl TableBuilder {
    pub(crate) fn new() -> Self {
        Self {
            file_io: None,
            metadata_location: None,
            metadata: None,
            identifier: None,
            readonly: false,
            disable_cache: false,
            cache_size_bytes: None,
            object_cache: None,
            footer_cache: None,
        }
    }

    /// Share one [`ObjectCache`] with every other table built from it; the cache must have been built on the same `FileIO` this builder is given.
    pub fn object_cache(mut self, object_cache: Arc<ObjectCache>) -> Self {
        self.object_cache = Some(object_cache);
        self
    }

    #[allow(missing_docs)]
    pub fn footer_cache(mut self, footer_cache: TableFooterCache) -> Self {
        self.footer_cache = Some(footer_cache);
        self
    }

    /// required - sets the necessary FileIO to use for the table
    pub fn file_io(mut self, file_io: FileIO) -> Self {
        self.file_io = Some(file_io);
        self
    }

    /// optional - sets the tables metadata location
    pub fn metadata_location<T: Into<String>>(mut self, metadata_location: T) -> Self {
        self.metadata_location = Some(metadata_location.into());
        self
    }

    /// required - passes in the TableMetadata to use for the Table
    pub fn metadata<T: Into<TableMetadataRef>>(mut self, metadata: T) -> Self {
        self.metadata = Some(metadata.into());
        self
    }

    /// required - passes in the TableIdent to use for the Table
    pub fn identifier(mut self, identifier: TableIdent) -> Self {
        self.identifier = Some(identifier);
        self
    }

    /// specifies if the Table is readonly or not (default not)
    pub fn readonly(mut self, readonly: bool) -> Self {
        self.readonly = readonly;
        self
    }

    /// specifies if the Table's metadata cache will be disabled,
    /// so that reads of Manifests and ManifestLists will never
    /// get cached.
    pub fn disable_cache(mut self) -> Self {
        self.disable_cache = true;
        self
    }

    /// optionally set a non-default metadata cache size
    pub fn cache_size_bytes(mut self, cache_size_bytes: u64) -> Self {
        self.cache_size_bytes = Some(cache_size_bytes);
        self
    }

    /// build the Table
    pub fn build(self) -> Result<Table> {
        let Self {
            file_io,
            metadata_location,
            metadata,
            identifier,
            readonly,
            disable_cache,
            cache_size_bytes,
            object_cache: shared_object_cache,
            footer_cache,
        } = self;

        let Some(file_io) = file_io else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "FileIO must be provided with TableBuilder.file_io()",
            ));
        };

        let Some(metadata) = metadata else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "TableMetadataRef must be provided with TableBuilder.metadata()",
            ));
        };

        let Some(identifier) = identifier else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "TableIdent must be provided with TableBuilder.identifier()",
            ));
        };

        let object_cache = if disable_cache {
            Arc::new(ObjectCache::with_disabled_cache(file_io.clone()))
        } else if let Some(shared) = shared_object_cache {
            shared
        } else if let Some(cache_size_bytes) = cache_size_bytes {
            Arc::new(ObjectCache::new_with_capacity(
                file_io.clone(),
                cache_size_bytes,
            ))
        } else {
            Arc::new(ObjectCache::new(file_io.clone()))
        };

        Ok(Table {
            file_io,
            metadata_location,
            metadata,
            identifier,
            readonly,
            object_cache,
            footer_cache,
        })
    }
}

/// Table represents a table in the catalog.
///
/// SECURITY (SEC-002): the derived `Debug` is safe for the ENUMERATED maps below only — it does
/// NOT make a `{:?}` / `tracing::info!(?table)` of a table wholesale credential-safe.
///
/// CLOSED: `metadata.properties` redacts through
/// [`TableMetadata`](crate::spec::TableMetadata)'s hand-written `Debug`, and `file_io` (also the
/// `FileIO` inside `object_cache`) redacts through `StorageConfig`'s. Both used to print table
/// properties and vended storage credentials in clear.
///
/// STILL IN CLEAR through `metadata`, pending the follow-up that gives each owning type its own
/// `Debug`: `snapshots[*].summary.additional_properties`, `encryption_keys[*].properties` and
/// `encrypted_key_metadata`, and `statistics[*].blob_metadata[*].properties` plus
/// `statistics[*].key_metadata`. The authoritative ledger is the `NAMED RESIDUE` note on
/// `TableMetadata`'s `Debug`.
///
/// Keep the closed half closed: any new field here that carries a raw property map must redact
/// through [`RedactedProps`](crate::io::RedactedProps), or this type needs its own `Debug`. Pinned
/// by `test_table_debug_redacts_secret_table_properties`.
#[derive(Debug, Clone)]
pub struct Table {
    file_io: FileIO,
    metadata_location: Option<String>,
    metadata: TableMetadataRef,
    identifier: TableIdent,
    readonly: bool,
    object_cache: Arc<ObjectCache>,
    footer_cache: Option<TableFooterCache>,
}

impl Table {
    /// Sets the [`Table`] metadata and returns an updated instance with the new metadata applied.
    pub fn with_metadata(mut self, metadata: TableMetadataRef) -> Self {
        self.metadata = metadata;
        self
    }

    /// Sets the [`Table`] metadata location and returns an updated instance.
    pub fn with_metadata_location(mut self, metadata_location: String) -> Self {
        self.metadata_location = Some(metadata_location);
        self
    }

    /// Returns a TableBuilder to build a table
    pub fn builder() -> TableBuilder {
        TableBuilder::new()
    }

    /// Returns table identifier.
    pub fn identifier(&self) -> &TableIdent {
        &self.identifier
    }
    /// Returns current metadata.
    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    /// Returns current metadata ref.
    pub fn metadata_ref(&self) -> TableMetadataRef {
        self.metadata.clone()
    }

    #[allow(missing_docs)]
    pub fn snapshot_ref(&self, ref_name: &str) -> Option<&SnapshotReference> {
        self.metadata.refs.get(ref_name)
    }

    /// Returns current metadata location.
    pub fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    /// Returns current metadata location in a result.
    pub fn metadata_location_result(&self) -> Result<&str> {
        self.metadata_location.as_deref().ok_or(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Metadata location does not exist for table: {}",
                self.identifier
            ),
        ))
    }

    /// Returns file io used in this table.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    pub fn with_file_io(mut self, file_io: FileIO) -> Self {
        self.file_io = file_io;
        self
    }

    #[allow(missing_docs)]
    pub fn begin_write(self) -> Result<(Table, WriteAttempt)> {
        let (file_io, attempt) = self.file_io.begin_write()?;
        Ok((self.with_file_io(file_io), attempt))
    }

    /// Returns this table's object cache
    pub fn object_cache(&self) -> Arc<ObjectCache> {
        self.object_cache.clone()
    }

    #[allow(missing_docs)]
    pub fn footer_cache(&self) -> Option<TableFooterCache> {
        self.footer_cache.clone()
    }

    /// Creates a table scan.
    pub fn scan(&self) -> TableScanBuilder<'_> {
        TableScanBuilder::new(self)
    }

    /// Creates a typed batch scan ([`BatchScan`]) — the Java `BatchScan` surface.
    ///
    /// Mirrors Java `Table.newBatchScan()` (→ `new BatchScanAdapter(newScan())`): a THIN typed
    /// adapter over the SAME planning pipeline as [`scan`](Self::scan), adding the BatchScan
    /// time-travel selectors [`use_snapshot`](BatchScan::use_snapshot) /
    /// [`use_ref`](BatchScan::use_ref) / [`as_of_time`](BatchScan::as_of_time). Its
    /// [`plan_files`](BatchScan::plan_files) / [`plan_tasks`](BatchScan::plan_tasks) DELEGATE 1:1
    /// to the underlying [`TableScan`](crate::scan::TableScan) — `table.batch_scan().plan_tasks()`
    /// yields the same groups as `table.scan().build()?.plan_tasks()`.
    pub fn batch_scan(&self) -> BatchScan<'_> {
        BatchScan::new(self)
    }

    /// Creates an incremental append scan, which plans the data files APPENDED between
    /// two snapshots — the range `(from_snapshot_id exclusive, to_snapshot_id inclusive]`,
    /// considering only `APPEND`-operation snapshots (overwrites and deletes in the range
    /// are excluded, and no delete files are applied).
    ///
    /// Mirrors Java `Table.newIncrementalAppendScan()` /
    /// `BaseIncrementalAppendScan`. See
    /// [`IncrementalAppendScanBuilder`](crate::scan::IncrementalAppendScanBuilder).
    pub fn incremental_append_scan(&self) -> IncrementalAppendScanBuilder<'_> {
        IncrementalAppendScanBuilder::new(self)
    }

    /// Creates an incremental changelog scan, which plans the row-level CHANGES committed
    /// between two snapshots — the range `(from_snapshot_id exclusive, to_snapshot_id
    /// inclusive]`. It emits an INSERT task per data file ADDED and a DELETE task per data
    /// file REMOVED by the snapshots in the range, each tagged with a change ordinal
    /// (oldest snapshot → 0) and its commit snapshot id. `Operation::Replace` snapshots
    /// (e.g. compaction) are excluded; a range whose snapshots carry row-level DELETE
    /// manifests is rejected (matching Java's current data-file-changelog limitation).
    ///
    /// Mirrors Java `Table.newIncrementalChangelogScan()` /
    /// `BaseIncrementalChangelogScan`. See
    /// [`IncrementalChangelogScanBuilder`](crate::scan::IncrementalChangelogScanBuilder).
    pub fn incremental_changelog_scan(&self) -> IncrementalChangelogScanBuilder<'_> {
        IncrementalChangelogScanBuilder::new(self)
    }

    /// Creates a metadata table which provides table-like APIs for inspecting metadata.
    /// See [`MetadataTable`] for more details.
    pub fn inspect(&self) -> MetadataTable<'_> {
        MetadataTable::new(self)
    }

    /// Returns the flag indicating whether the `Table` is readonly or not
    pub fn readonly(&self) -> bool {
        self.readonly
    }

    #[allow(missing_docs)]
    pub async fn can_delete_using_metadata(
        &self,
        predicate: &Predicate,
        branch: Option<&str>,
        case_sensitive: bool,
    ) -> Result<bool> {
        let metadata = self.metadata();
        let schema = metadata.current_schema().clone();

        if selects_partitions(predicate, metadata, &schema, case_sensitive)? {
            return Ok(true);
        }

        let mut builder = self
            .scan()
            .with_case_sensitive(case_sensitive)
            .with_file_prune_only(predicate.clone());
        if let Some(branch) = branch {
            builder = builder.use_ref(branch);
        }
        let scan = builder.build()?;

        let strict_bound = predicate.clone().rewrite_not().bind(schema.clone(), true)?;

        let mut evaluators: HashMap<i32, ExpressionEvaluator> = HashMap::new();
        let Some(plan_context) = scan.plan_context() else {
            return Ok(true);
        };
        plan_context
            .try_for_each_data_file(|data_file| {
                let spec_id = data_file.partition_spec_id;
                let evaluator = match evaluators.entry(spec_id) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| {
                            Error::new(
                                ErrorKind::DataInvalid,
                                format!("Cannot resolve partition spec id {spec_id}"),
                            )
                        })?;
                        let partition_schema = Arc::new(
                            Schema::builder()
                                .with_schema_id(spec.spec_id())
                                .with_fields(
                                    spec.partition_type(schema.as_ref())?.fields().to_owned(),
                                )
                                .build()?,
                        );
                        let projected = StrictProjection::new(spec.clone())
                            .strict_project(&strict_bound)?
                            .rewrite_not()
                            .bind(partition_schema, true)?;
                        entry.insert(ExpressionEvaluator::new(projected))
                    }
                };
                Ok(evaluator.eval(data_file)?
                    || StrictMetricsEvaluator::eval(&strict_bound, data_file)?)
            })
            .await
    }

    /// Returns the current schema as a shared reference.
    pub fn current_schema_ref(&self) -> SchemaRef {
        self.metadata.current_schema().clone()
    }

    /// Create a reader for the table.
    pub fn reader_builder(&self) -> ArrowReaderBuilder {
        let mut builder = ArrowReaderBuilder::new(self.file_io.clone());
        if let Some(cache) = self.footer_cache.clone() {
            builder = builder.with_footer_cache(cache);
        }
        builder
    }
}

fn selects_partitions(
    predicate: &Predicate,
    metadata: &TableMetadata,
    schema: &SchemaRef,
    case_sensitive: bool,
) -> Result<bool> {
    let bound = predicate
        .clone()
        .rewrite_not()
        .bind(schema.clone(), case_sensitive)?;
    for spec in metadata.partition_specs_iter() {
        if spec.is_unpartitioned() {
            return Ok(false);
        }
        let partition_schema = Arc::new(
            Schema::builder()
                .with_schema_id(spec.spec_id())
                .with_fields(spec.partition_type(schema)?.fields().to_owned())
                .build()?,
        );
        let inclusive = InclusiveProjection::new(spec.clone())
            .project(&bound)?
            .rewrite_not()
            .bind(partition_schema.clone(), case_sensitive)?;
        let strict = StrictProjection::new(spec.clone())
            .strict_project(&bound)?
            .rewrite_not()
            .bind(partition_schema, case_sensitive)?;
        if inclusive != strict {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `StaticTable` is a read-only table struct that can be created from a metadata file or from `TableMetaData` without a catalog.
/// It can only be used to read metadata and for table scan.
/// # Examples
///
/// ```rust, no_run
/// # use iceberg::io::FileIO;
/// # use iceberg::table::StaticTable;
/// # use iceberg::TableIdent;
/// # async fn example() {
/// let metadata_file_location = "s3://bucket_name/path/to/metadata.json";
/// let file_io = FileIO::new_with_fs();
/// let static_identifier = TableIdent::from_strs(["static_ns", "static_table"]).unwrap();
/// let static_table =
///     StaticTable::from_metadata_file(&metadata_file_location, static_identifier, file_io)
///         .await
///         .unwrap();
/// let snapshot_id = static_table
///     .metadata()
///     .current_snapshot()
///     .unwrap()
///     .snapshot_id();
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct StaticTable(Table);

impl StaticTable {
    /// Creates a static table from a given `TableMetadata` and `FileIO`
    pub async fn from_metadata(
        metadata: TableMetadata,
        table_ident: TableIdent,
        file_io: FileIO,
    ) -> Result<Self> {
        let table = Table::builder()
            .metadata(metadata)
            .identifier(table_ident)
            .file_io(file_io.clone())
            .readonly(true)
            .build();

        Ok(Self(table?))
    }
    /// Creates a static table directly from metadata file and `FileIO`
    pub async fn from_metadata_file(
        metadata_location: &str,
        table_ident: TableIdent,
        file_io: FileIO,
    ) -> Result<Self> {
        let metadata = TableMetadata::read_from(&file_io, metadata_location).await?;

        let table = Table::builder()
            .metadata(metadata)
            .metadata_location(metadata_location)
            .identifier(table_ident)
            .file_io(file_io.clone())
            .readonly(true)
            .build();

        Ok(Self(table?))
    }

    /// Create a TableScanBuilder for the static table.
    pub fn scan(&self) -> TableScanBuilder<'_> {
        self.0.scan()
    }

    /// Get TableMetadataRef for the static table
    pub fn metadata(&self) -> TableMetadataRef {
        self.0.metadata_ref()
    }

    /// Consumes the `StaticTable` and return it as a `Table`
    /// Please use this method carefully as the Table it returns remains detached from a catalog
    /// and can't be used to perform modifications on the table.
    pub fn into_table(self) -> Table {
        self.0
    }

    /// Create a reader for the table.
    pub fn reader_builder(&self) -> ArrowReaderBuilder {
        ArrowReaderBuilder::new(self.0.file_io.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_static_table_from_file() {
        let metadata_file_name = "TableMetadataV2Valid.json";
        let metadata_file_path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_file_name
        );
        let file_io = FileIO::new_with_fs();
        let static_identifier = TableIdent::from_strs(["static_ns", "static_table"]).unwrap();
        let static_table =
            StaticTable::from_metadata_file(&metadata_file_path, static_identifier, file_io)
                .await
                .unwrap();
        let snapshot_id = static_table
            .metadata()
            .current_snapshot()
            .unwrap()
            .snapshot_id();
        assert_eq!(
            snapshot_id, 3055729675574597004,
            "snapshot id from metadata don't match"
        );
    }

    #[tokio::test]
    async fn test_static_into_table() {
        let metadata_file_name = "TableMetadataV2Valid.json";
        let metadata_file_path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_file_name
        );
        let file_io = FileIO::new_with_fs();
        let static_identifier = TableIdent::from_strs(["static_ns", "static_table"]).unwrap();
        let static_table =
            StaticTable::from_metadata_file(&metadata_file_path, static_identifier, file_io)
                .await
                .unwrap();
        let table = static_table.into_table();
        assert!(table.readonly());
        assert_eq!(table.identifier.name(), "static_table");
        assert_eq!(
            table.metadata_location(),
            Some(metadata_file_path).as_deref()
        );
    }

    #[tokio::test]
    async fn test_table_readonly_flag() {
        let metadata_file_name = "TableMetadataV2Valid.json";
        let metadata_file_path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_file_name
        );
        let file_io = FileIO::new_with_fs();
        let metadata_file = file_io.new_input(metadata_file_path).unwrap();
        let metadata_file_content = metadata_file.read().await.unwrap();
        let table_metadata =
            serde_json::from_slice::<TableMetadata>(&metadata_file_content).unwrap();
        let static_identifier = TableIdent::from_strs(["ns", "table"]).unwrap();
        let table = Table::builder()
            .metadata(table_metadata)
            .identifier(static_identifier)
            .file_io(file_io.clone())
            .build()
            .unwrap();
        assert!(!table.readonly());
        assert_eq!(table.identifier.name(), "table");
    }

    /// SECURITY (SEC-002): `Table` is the facade nearly every caller holds, it derives `Debug`, and
    /// it embeds both a `TableMetadataRef` and a `FileIO`. A single `tracing::info!(?table)` —
    /// including one in downstream code this crate does not control — used to print every table
    /// property in clear. This pins the composition end-to-end for the two property maps SEC-002
    /// closed — `TableMetadata.properties` and `StorageConfig.props` — whichever of the two
    /// carries the secret. It is NOT a blanket claim about the facade: the nested maps enumerated
    /// in the `NAMED RESIDUE` note on `TableMetadata`'s `Debug` still render through `metadata`.
    ///
    /// MUTATION (RED against the pre-change code): put `Debug` back in the `derive` list on
    /// `TableMetadata` and delete its hand-written `impl std::fmt::Debug`. (The `FileIO` half is
    /// separately RED under reverting `StorageConfig`'s hand-written `Debug`.)
    #[tokio::test]
    async fn test_table_debug_redacts_secret_table_properties() {
        const TABLE_SENTINEL: &str = "SENTINEL_TABLE_PROPERTY_IN_TABLE_DEBUG";
        const FILE_IO_SENTINEL: &str = "SENTINEL_VENDED_CREDENTIAL_IN_TABLE_DEBUG";

        let metadata_file_path = format!(
            "{}/testdata/table_metadata/TableMetadataV2Valid.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let metadata_file_content =
            std::fs::read(&metadata_file_path).expect("read the v2 metadata fixture");
        let mut table_metadata = serde_json::from_slice::<TableMetadata>(&metadata_file_content)
            .expect("parse the v2 metadata fixture");
        table_metadata
            .properties
            .insert("s3.session-token".to_string(), TABLE_SENTINEL.to_string());
        table_metadata
            .properties
            .insert("write.format.default".to_string(), "parquet".to_string());

        let file_io = repark_iceberg_io::FileIOBuilder::new(Arc::new(
            repark_iceberg_io::LocalFsStorageFactory,
        ))
        .with_prop("s3.secret-access-key", FILE_IO_SENTINEL)
        .with_prop("s3.endpoint", "http://localhost:9000")
        .build();

        let table = Table::builder()
            .metadata(table_metadata)
            .identifier(TableIdent::from_strs(["ns", "table"]).expect("build the identifier"))
            .file_io(file_io)
            .build()
            .expect("build the table");

        let debug = format!("{table:?}");

        assert!(
            !debug.contains(TABLE_SENTINEL),
            "Table Debug leaked a secret TABLE property: {debug}"
        );
        assert!(
            !debug.contains(FILE_IO_SENTINEL),
            "Table Debug leaked a vended FileIO credential: {debug}"
        );
        // Anti-vacuity: the facade must still identify itself and keep its non-secret diagnostics,
        // or this would pass against a Debug that rendered nothing.
        assert!(
            debug.contains("Table") && debug.contains("ns") && debug.contains("table"),
            "Table Debug dropped its identifier: {debug}"
        );
        assert!(
            debug.contains("parquet") && debug.contains("http://localhost:9000"),
            "Table Debug over-redacted its non-secret properties: {debug}"
        );
    }
}
