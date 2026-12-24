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

use std::sync::Arc;

use futures::channel::mpsc::Sender;
use futures::{SinkExt, TryFutureExt};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_expr::visitors::inclusive_metrics_evaluator::InclusiveMetricsEvaluator;
use repark_iceberg_expr::visitors::residual_evaluator::ResidualEvaluator;
use repark_iceberg_format::expr::{BoundPredicate, Predicate};
use repark_iceberg_format::metadata_columns::{RESERVED_FIELD_ID_PARTITION, schema_with_partition};
use repark_iceberg_format::spec::{
    DataContentType, DataFile, Manifest, ManifestContentType, ManifestEntry, ManifestEntryRef,
    ManifestFile, ManifestList, NameMapping, PartitionSpecRef, SchemaRef, SnapshotRef, StructType,
    TableMetadata, TableMetadataRef, TableProperties,
};
use repark_iceberg_read::arrow::partition_constant::unified_partition_type;
use repark_iceberg_read::scan::FileScanTask;

use crate::delete_file_index::DeleteFileIndex;
use crate::object_cache::ObjectCache;
use crate::scan::metrics_collector::ScanMetricsCollector;
use crate::scan::prune_counts::{PlanPruneCounts, PruneCounter};
use crate::scan::{
    BoundPredicates, ExpressionEvaluatorCache, ManifestEvaluatorCache, PartitionFilterCache,
};

/// Parses the table's `schema.name-mapping.default` property into a shared [`NameMapping`],
/// mirroring Java `NameMappingParser.fromJson(String)`. Java delegates to `JsonUtil.parse` →
/// `ObjectMapper.readValue(json, JsonNode.class)` and wraps any parse `IOException` in an
/// `UncheckedIOException` (verified in `iceberg-core-1.10.0.jar` bytecode): a present-but-
/// unparsable value is therefore a LOUD failure, not a silent fallback. An ABSENT property
/// yields `None` — Java's caller passes `null` and never invokes `fromJson`, so the reader keeps
/// its positional field-id fallback for that table.
///
/// Called ONCE per plan; the returned `Arc` is threaded onto every [`FileScanTask`] the plan
/// produces (via [`ManifestFileContext`] → [`ManifestEntryContext`]), so no task re-parses. An
/// empty or whitespace-only value fails to parse — matching Java, where Jackson reports
/// "no content" and the `UncheckedIOException` propagates — surfacing here as a typed
/// [`DataInvalid`](crate::ErrorKind::DataInvalid) error that names the property.
///
/// [`FileScanTask`]: crate::scan::FileScanTask
pub fn parse_name_mapping(table_metadata: &TableMetadata) -> Result<Option<Arc<NameMapping>>> {
    let Some(json) = table_metadata
        .properties()
        .get(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
    else {
        return Ok(None);
    };

    let name_mapping: NameMapping = serde_json::from_str(json).map_err(|err| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Failed to parse table property `{}` as a name mapping",
                TableProperties::PROPERTY_DEFAULT_NAME_MAPPING
            ),
        )
        .with_source(err)
    })?;

    Ok(Some(Arc::new(name_mapping)))
}

/// Wraps a [`ManifestFile`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestFileContext {
    scope: ManifestScope,

    sender: Sender<ManifestEntryContext>,
}

pub(crate) struct ManifestScope {
    manifest_file: ManifestFile,

    field_ids: Arc<Vec<i32>>,
    bound_predicates: Option<Arc<BoundPredicates>>,
    object_cache: Arc<ObjectCache>,
    snapshot_schema: SchemaRef,
    expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,
    delete_file_index: DeleteFileIndex,
    case_sensitive: bool,
    prune_counts: Arc<PlanPruneCounts>,

    /// The residual evaluator for this manifest's (spec, snapshot filter) pair,
    /// built once per manifest file and shared across its entries. `None` when the
    /// scan has no row filter **or** residual application is disabled via
    /// [`TableScanBuilder::with_file_prune_only`](crate::scan::TableScanBuilder::with_file_prune_only)
    /// (plan-time prune still runs; every task then carries no per-row residual).
    residual_evaluator: Option<Arc<ResidualEvaluator>>,

    /// The partition spec this manifest's files were written under (Java `file.spec()`),
    /// resolved once per manifest from its `partition_spec_id` and shared across its
    /// entries. Threaded onto each [`FileScanTask`] so the arrow reader can materialize
    /// identity-partition columns as constants from partition metadata (Java
    /// `PartitionUtil.constantsMap`). `None` only when the spec id cannot be resolved
    /// in the table metadata, in which case the reader reads those columns from the file.
    partition_spec: Option<PartitionSpecRef>,

    partition_type_union: Option<Arc<StructType>>,

    /// The table's default name mapping (property `schema.name-mapping.default`), parsed once per
    /// plan and shared across every manifest. Threaded onto each [`FileScanTask`] so the arrow
    /// reader can resolve field ids by column name when a data file lacks embedded field ids (the
    /// `add_files` migration pattern; Java `ParquetSchemaUtil.applyNameMapping`). `None` when the
    /// table has no name-mapping property (the reader then uses positional fallback ids).
    ///
    /// [`FileScanTask`]: crate::scan::FileScanTask
    name_mapping: Option<Arc<NameMapping>>,
}

/// Wraps a [`ManifestEntryRef`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestEntryContext {
    pub manifest_entry: ManifestEntryRef,

    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,
    pub field_ids: Arc<Vec<i32>>,
    pub bound_predicates: Option<Arc<BoundPredicates>>,
    pub partition_spec_id: i32,
    pub snapshot_schema: SchemaRef,
    pub delete_file_index: DeleteFileIndex,
    pub case_sensitive: bool,
    pub prune_counts: Arc<PlanPruneCounts>,

    /// The residual evaluator for the scan's (spec, snapshot filter) pair, shared
    /// across the manifest's entries. `None` when the scan has no row filter or
    /// residual application is disabled (`with_file_prune_only`).
    pub residual_evaluator: Option<Arc<ResidualEvaluator>>,

    /// The partition spec this entry's file was written under, shared from the
    /// manifest context (all entries in one manifest share one spec id). Threaded
    /// onto the produced [`FileScanTask`] to activate identity-partition constant
    /// materialization in the arrow reader (Java `PartitionUtil.constantsMap`).
    pub partition_spec: Option<PartitionSpecRef>,

    pub partition_type_union: Option<Arc<StructType>>,

    /// The table's default name mapping, shared from the manifest context (parsed once per plan).
    /// Threaded onto the produced [`FileScanTask`] so the arrow reader resolves field ids by column
    /// name for data files that lack embedded field ids. `None` when the table has no name-mapping
    /// property.
    ///
    /// [`FileScanTask`]: crate::scan::FileScanTask
    pub name_mapping: Option<Arc<NameMapping>>,
}

impl ManifestFileContext {
    /// Consumes this [`ManifestFileContext`], fetching its Manifest from FileIO and then
    /// streaming its constituent [`ManifestEntries`] to the channel provided in the context
    pub(crate) async fn fetch_manifest_and_stream_manifest_entries(self) -> Result<()> {
        let ManifestFileContext { scope, mut sender } = self;
        let manifest = scope.load_manifest().await?;

        for manifest_entry_context in scope.entry_contexts(&manifest) {
            sender
                .send(manifest_entry_context)
                .map_err(|_| Error::new(ErrorKind::Unexpected, "mpsc channel SendError"))
                .await?;
        }

        Ok(())
    }
}

impl ManifestScope {
    pub(crate) fn is_delete_manifest(&self) -> bool {
        self.manifest_file.content == ManifestContentType::Deletes
    }

    pub(crate) async fn load_manifest(&self) -> Result<Arc<Manifest>> {
        // Table/snapshot schema as fallback when the manifest's embedded `schema` key
        // fails strict SchemaEnum parse (QD: DuckDB writer malformation).
        self.object_cache
            .get_manifest(&self.manifest_file, Some(self.snapshot_schema.clone()))
            .await
    }

    pub(crate) fn entry_contexts<'a>(
        &'a self,
        manifest: &'a Manifest,
    ) -> impl Iterator<Item = ManifestEntryContext> + Send + 'a {
        let partition_type = self
            .partition_spec
            .as_ref()
            .and_then(|spec| spec.partition_type(&self.snapshot_schema).ok());

        manifest
            .entries()
            .iter()
            .map(move |manifest_entry| ManifestEntryContext {
                // TODO: refactor to avoid the expensive ManifestEntry clone
                manifest_entry: ManifestEntry::with_promoted_partition(
                    manifest_entry,
                    partition_type.as_ref(),
                ),
                expression_evaluator_cache: self.expression_evaluator_cache.clone(),
                field_ids: self.field_ids.clone(),
                partition_spec_id: self.manifest_file.partition_spec_id,
                bound_predicates: self.bound_predicates.clone(),
                snapshot_schema: self.snapshot_schema.clone(),
                delete_file_index: self.delete_file_index.clone(),
                case_sensitive: self.case_sensitive,
                prune_counts: Arc::clone(&self.prune_counts),
                residual_evaluator: self.residual_evaluator.clone(),
                partition_spec: self.partition_spec.clone(),
                partition_type_union: self.partition_type_union.clone(),
                name_mapping: self.name_mapping.clone(),
            })
    }
}

impl ManifestEntryContext {
    /// consume this `ManifestEntryContext`, returning a `FileScanTask`
    /// created from it
    pub(crate) async fn into_file_scan_task(self) -> Result<FileScanTask> {
        let deletes = self
            .delete_file_index
            .get_deletes_for_data_file(
                self.manifest_entry.data_file(),
                self.manifest_entry.sequence_number(),
            )
            .await?;

        // Compute the PARTITION-REDUCED residual for this file (Java
        // `BaseFileScanTask.residual()` = `residuals.residualFor(file.partition())`).
        //
        // Correctness invariant: every row in a data file belongs to that file's
        // single partition tuple, so the partition-implied conditions the residual
        // drops are TRUE for every row in the file. Filtering rows with the residual
        // therefore yields exactly the same rows as filtering with the full snapshot
        // filter — the reduction is result-preserving, only cheaper. When the scan has
        // no filter (no residual evaluator) the task carries no predicate, and for an
        // unpartitioned spec the residual equals the full filter (behavior unchanged).
        let predicate = self.residual_predicate()?;

        Ok(FileScanTask {
            file_size_in_bytes: self.manifest_entry.file_size_in_bytes(),
            start: 0,
            length: self.manifest_entry.file_size_in_bytes(),
            record_count: Some(self.manifest_entry.record_count()),
            file_record_count: Some(self.manifest_entry.record_count()),

            // Arc-share path/projection/deletes so split/sub_task only pointer-clones them
            // (FK2.1). Path comes from the already-owned manifest entry string.
            data_file_path: Arc::from(self.manifest_entry.file_path()),
            data_file_format: self.manifest_entry.file_format(),

            schema: self.task_schema()?,
            // field_ids is already Arc<Vec<i32>> on the plan context — share the slice.
            project_field_ids: Arc::from(self.field_ids.as_slice()),
            predicate,

            deletes: Arc::from(deletes),

            // Include partition data and spec from manifest entry. The spec activates the
            // reader's identity-partition constant-materialization path (Java
            // `PartitionUtil.constantsMap`): identity-transform partition columns are
            // materialized as constants from THIS file's partition metadata (under the
            // file's own spec) instead of being read from the data file. Non-identity
            // transforms (bucket/truncate/...) are read from the file. The spec is resolved
            // once per manifest from its `partition_spec_id`, so a multi-spec scan
            // materializes each file's constants under its own spec.
            // V3 row lineage from the manifest entry: `first_row_id` as `assign_first_row_ids`
            // resolved it, and the entry's own sequence number. Both `None` on a V1/V2 table, which
            // reads as all-NULL.
            first_row_id: self.manifest_entry.data_file.first_row_id(),
            file_sequence_number: self.manifest_entry.file_sequence_number,
            partition: Some(self.manifest_entry.data_file.partition.clone()),
            partition_spec: self.partition_spec.clone(),
            // The table's default name mapping (property `schema.name-mapping.default`), parsed
            // ONCE per plan and shared down PlanContext → ManifestFileContext → here. The arrow
            // reader applies it when THIS data file lacks embedded field ids (Java
            // `ParquetSchemaUtil.applyNameMapping`); `None` when the table has no such property.
            name_mapping: self.name_mapping.clone(),
            case_sensitive: self.case_sensitive,

            // Thread the data file's split offsets (Java `ContentFile.splitOffsets()`, field id
            // 132 — Parquet row-group offsets) onto the whole-file task so the split layer
            // (`FileScanTask::split` / `TableScan::plan_tasks`) can take the offsets-aware branch
            // (Java `BaseContentScanTask.split`). `None` when the manifest entry has no offsets.
            split_offsets: self
                .manifest_entry
                .data_file()
                .split_offsets()
                .map(<[i64]>::to_vec),
        })
    }

    /// Computes the bound row filter this file's reader should apply: the
    /// partition-reduced residual of the scan's snapshot filter for this file's
    /// partition tuple.
    ///
    /// Returns `None` when the scan has no filter **or** residual application is
    /// disabled (`with_file_prune_only` / `apply_residual_filter = false`). Otherwise
    /// it evaluates the pre-built [`ResidualEvaluator`] against this file's partition
    /// and binds the resulting (unbound) residual `Predicate` back to the snapshot
    /// schema — the `BoundPredicate` the reader consumes. A residual of `AlwaysTrue`
    /// binds to `BoundPredicate::AlwaysTrue` (the reader applies no per-row filtering);
    /// an `AlwaysFalse` residual binds to `BoundPredicate::AlwaysFalse` (the file
    /// produces no rows).
    ///
    /// Residuals are memoized per partition on the shared [`ResidualEvaluator`] so
    /// many files in the same partition do not re-run `residual_for` + bind. The
    /// memo already returns [`Arc<BoundPredicate>`] — we Arc-clone it onto the task
    /// (FK2.1) instead of deep-cloning the tree.
    fn residual_predicate(&self) -> Result<Option<Arc<BoundPredicate>>> {
        let Some(residual_evaluator) = self.residual_evaluator.as_ref() else {
            return Ok(None);
        };

        let bound = residual_evaluator.residual_bound_for(
            self.manifest_entry.data_file().partition(),
            self.snapshot_schema.clone(),
            self.case_sensitive,
        )?;
        Ok(Some(bound))
    }

    pub(crate) fn survives_plan_filter(&self) -> Result<bool> {
        survives_plan_filter(
            &self.manifest_entry,
            self.partition_spec_id,
            self.bound_predicates.as_deref(),
            &self.expression_evaluator_cache,
            Some(&self.prune_counts),
        )
    }

    fn task_schema(&self) -> Result<SchemaRef> {
        if self.field_ids.contains(&RESERVED_FIELD_ID_PARTITION)
            && let Some(partition_union) = self.partition_type_union.as_deref()
        {
            return Ok(Arc::new(schema_with_partition(
                &self.snapshot_schema,
                partition_union,
            )?));
        }
        Ok(self.snapshot_schema.clone())
    }
}

fn survives_plan_filter(
    manifest_entry: &ManifestEntry,
    partition_spec_id: i32,
    bound_predicates: Option<&BoundPredicates>,
    expression_evaluator_cache: &ExpressionEvaluatorCache,
    prune_counts: Option<&PlanPruneCounts>,
) -> Result<bool> {
    if !manifest_entry.is_alive() {
        return Ok(false);
    }

    if manifest_entry.content_type() != DataContentType::Data {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Encountered an entry for a delete file in a data file manifest",
        ));
    }

    if let Some(BoundPredicates {
        snapshot_bound_predicate,
        partition_bound_predicate,
    }) = bound_predicates
    {
        let expression_evaluator =
            expression_evaluator_cache.get(partition_spec_id, partition_bound_predicate);

        let count = |counter| {
            if let Some(counts) = prune_counts {
                counts.add(counter, 1);
            }
        };
        count(PruneCounter::DataFilesConsidered);
        if !expression_evaluator.eval(manifest_entry.data_file())? {
            count(PruneCounter::DataFilesSkippedPartition);
            return Ok(false);
        }

        if !InclusiveMetricsEvaluator::eval(
            snapshot_bound_predicate,
            manifest_entry.data_file(),
            false,
        )? {
            count(PruneCounter::DataFilesSkippedStatistics);
            return Ok(false);
        }
    } else if let Some(counts) = prune_counts {
        counts.add(PruneCounter::DataFilesConsidered, 1);
    }

    Ok(true)
}

/// PlanContext wraps a [`SnapshotRef`] alongside all the other
/// objects that are required to perform a scan file plan.
#[derive(Debug)]
pub(crate) struct PlanContext {
    pub snapshot: SnapshotRef,

    pub table_metadata: TableMetadataRef,
    pub snapshot_schema: SchemaRef,
    pub case_sensitive: bool,
    pub predicate: Option<Arc<Predicate>>,
    pub snapshot_bound_predicate: Option<Arc<BoundPredicate>>,
    /// When `false`, plan-time pruning still uses [`snapshot_bound_predicate`], but no
    /// residual evaluator is built and [`FileScanTask`] carries `predicate: None`. Set by
    /// [`TableScanBuilder::with_file_prune_only`](crate::scan::TableScanBuilder::with_file_prune_only).
    pub apply_residual_filter: bool,
    pub object_cache: Arc<ObjectCache>,
    pub field_ids: Arc<Vec<i32>>,

    /// The table's default name mapping (property `schema.name-mapping.default`), parsed ONCE per
    /// plan via [`parse_name_mapping`] and shared (as an `Arc`) onto every manifest/file context
    /// so no task re-parses. `None` when the table has no name-mapping property (readers then use
    /// positional fallback field ids for id-less data files).
    pub name_mapping: Option<Arc<NameMapping>>,

    pub partition_filter_cache: Arc<PartitionFilterCache>,
    pub manifest_evaluator_cache: Arc<ManifestEvaluatorCache>,
    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,

    /// The metrics collector for this scan, when a [`MetricsReporter`] was configured.
    ///
    /// `Some` only when the scan opted in to metrics
    /// (`TableScanBuilder::with_metrics_reporter`). When `None`, the planning path counts
    /// nothing — the manifest-prune accounting below is gated on `Some`, so the
    /// un-instrumented scan is byte-for-byte unchanged (Java's metrics are a no-op
    /// `ScanMetrics.noop()` when no reporter is set).
    ///
    /// [`MetricsReporter`]: crate::metrics::MetricsReporter
    pub metrics_collector: Option<Arc<ScanMetricsCollector>>,
    pub prune_counts: Arc<PlanPruneCounts>,
}

impl PlanContext {
    pub(crate) async fn get_manifest_list(&self) -> Result<Arc<ManifestList>> {
        self.object_cache
            .as_ref()
            .get_manifest_list(&self.snapshot, &self.table_metadata)
            .await
    }

    /// Records (when metrics are enabled) that a manifest was pruned by the partition
    /// filter, on the data or delete counter per its content type. A no-op when no
    /// collector is configured — keeping the un-instrumented path unchanged.
    fn record_manifest_skipped(&self, is_delete_manifest: bool) {
        if let Some(collector) = self.metrics_collector.as_ref() {
            if is_delete_manifest {
                collector.increment_skipped_delete_manifests();
            } else {
                collector.increment_skipped_data_manifests();
            }
        }
    }

    /// Records (when metrics are enabled) that a manifest survived pruning and will be
    /// scanned, on the data or delete counter per its content type. A no-op when no
    /// collector is configured.
    fn record_manifest_scanned(&self, is_delete_manifest: bool) {
        if let Some(collector) = self.metrics_collector.as_ref() {
            if is_delete_manifest {
                collector.increment_scanned_delete_manifests();
            } else {
                collector.increment_scanned_data_manifests();
            }
        }
    }

    fn get_partition_filter(&self, manifest_file: &ManifestFile) -> Result<Arc<BoundPredicate>> {
        let partition_spec_id = manifest_file.partition_spec_id;

        // Use the scan-level snapshot-bound predicate — do not re-bind the unbound filter
        // on every manifest (the bind already ran once at `TableScanBuilder::build`).
        let snapshot_bound = self.snapshot_bound_predicate.as_ref().ok_or(Error::new(
            ErrorKind::Unexpected,
            "Expected a snapshot-bound predicate but none present",
        ))?;

        let partition_filter = self.partition_filter_cache.get(
            partition_spec_id,
            &self.table_metadata,
            &self.snapshot_schema,
            self.case_sensitive,
            snapshot_bound.as_ref(),
        )?;

        Ok(partition_filter)
    }

    pub(crate) fn build_manifest_scopes(
        &self,
        manifest_list: Arc<ManifestList>,
        delete_file_idx: &DeleteFileIndex,
    ) -> Result<Vec<ManifestScope>> {
        let mut manifest_files = manifest_list.entries().to_vec();
        // Sort manifest files to process delete manifests first.
        manifest_files.sort_by_key(|m| match m.content {
            ManifestContentType::Deletes => 0,
            ManifestContentType::Data => 1,
        });

        self.scopes_of_files(&manifest_files, delete_file_idx)
    }

    /// Builds [`ManifestFileContext`]s for an explicit, caller-selected set of
    /// [`ManifestFile`]s, reusing the same partition-filter pruning and residual-evaluator
    /// construction as the full-snapshot scan.
    pub(crate) fn build_manifest_file_contexts_from_files(
        &self,
        manifest_files: Vec<ManifestFile>,
        tx_data: Sender<ManifestEntryContext>,
        delete_file_idx: DeleteFileIndex,
        delete_file_tx: Sender<ManifestEntryContext>,
    ) -> Result<Box<impl Iterator<Item = Result<ManifestFileContext>> + 'static>> {
        // TODO: Ideally we could ditch this intermediate Vec as we return an iterator.
        let mut filtered_mfcs = vec![];
        for scope in self.scopes_of_files(&manifest_files, &delete_file_idx)? {
            let sender = if scope.is_delete_manifest() {
                delete_file_tx.clone()
            } else {
                tx_data.clone()
            };
            filtered_mfcs.push(Ok(ManifestFileContext { scope, sender }));
        }

        Ok(Box::new(filtered_mfcs.into_iter()))
    }

    fn scopes_of_files(
        &self,
        manifest_files: &[ManifestFile],
        delete_file_idx: &DeleteFileIndex,
    ) -> Result<Vec<ManifestScope>> {
        let mut scopes = vec![];
        for manifest_file in manifest_files {
            let is_delete_manifest = manifest_file.content == ManifestContentType::Deletes;

            let partition_bound_predicate = if self.predicate.is_some() {
                let partition_bound_predicate = self.get_partition_filter(manifest_file)?;

                // evaluate the ManifestFile against the partition filter. Skip
                // if it cannot contain any matching rows
                if !self
                    .manifest_evaluator_cache
                    .get(
                        manifest_file.partition_spec_id,
                        partition_bound_predicate.clone(),
                    )
                    .eval(manifest_file)?
                {
                    // A pruned manifest is a SKIPPED manifest (Java `ManifestGroup`'s
                    // `CloseableIterable.filter(scanMetrics.skippedDataManifests(), ...)`).
                    // Gated on a configured collector so the no-reporter path is unchanged.
                    self.record_manifest_skipped(is_delete_manifest);
                    if !is_delete_manifest {
                        self.prune_counts
                            .add(PruneCounter::DataManifestsConsidered, 1);
                        self.prune_counts
                            .add(PruneCounter::DataManifestsSkippedPartition, 1);
                    }
                    continue;
                }

                Some(partition_bound_predicate)
            } else {
                None
            };

            // The manifest survived pruning (or there was no filter): it is SCANNED (Java
            // `CloseableIterable.count(scanMetrics.scannedDataManifests(), matchingManifests)`).
            self.record_manifest_scanned(is_delete_manifest);
            if !is_delete_manifest {
                self.prune_counts
                    .add(PruneCounter::DataManifestsConsidered, 1);
            }

            scopes.push(self.create_manifest_scope(
                manifest_file,
                partition_bound_predicate,
                delete_file_idx.clone(),
            )?);
        }

        Ok(scopes)
    }

    fn create_manifest_scope(
        &self,
        manifest_file: &ManifestFile,
        partition_filter: Option<Arc<BoundPredicate>>,
        delete_file_index: DeleteFileIndex,
    ) -> Result<ManifestScope> {
        // Share the already-Arc'd predicates — do not deep-clone the bound trees per manifest.
        let bound_predicates =
            if let (Some(partition_bound_predicate), Some(snapshot_bound_predicate)) =
                (partition_filter, self.snapshot_bound_predicate.clone())
            {
                Some(Arc::new(BoundPredicates {
                    partition_bound_predicate,
                    snapshot_bound_predicate,
                }))
            } else {
                None
            };

        // Resolve the spec this manifest's files were written with (Java
        // `file.spec()`), used to build the residual evaluator below. All files in one
        // manifest share this spec id, so it is resolved once per manifest file.
        let partition_spec = self
            .table_metadata
            .partition_spec_by_id(manifest_file.partition_spec_id)
            .cloned();

        let partition_type_union = if self.field_ids.contains(&RESERVED_FIELD_ID_PARTITION) {
            let specs: Vec<PartitionSpecRef> = self
                .table_metadata
                .partition_specs
                .values()
                .cloned()
                .collect();
            Some(Arc::new(unified_partition_type(
                &specs,
                &self.snapshot_schema,
            )?))
        } else {
            None
        };

        // Build the residual evaluator once per manifest file, sharing it across all
        // entries (the spec + snapshot filter are constant within a manifest). It is
        // only needed when the scan has a row filter AND residual application is
        // enabled (`apply_residual_filter`; cleared by `with_file_prune_only`).
        // When the spec is unpartitioned (or missing) the evaluator returns the filter
        // verbatim, so each task keeps the full filter.
        let residual_evaluator = if self.apply_residual_filter {
            match (&self.snapshot_bound_predicate, &partition_spec) {
                (Some(snapshot_bound_predicate), Some(spec)) => {
                    Some(Arc::new(ResidualEvaluator::of(
                        spec.clone(),
                        &self.snapshot_schema,
                        snapshot_bound_predicate.as_ref().clone(),
                        self.case_sensitive,
                    )?))
                }
                (Some(snapshot_bound_predicate), None) => {
                    Some(Arc::new(ResidualEvaluator::unpartitioned(
                        snapshot_bound_predicate.as_ref().clone(),
                        self.case_sensitive,
                    )))
                }
                (None, _) => None,
            }
        } else {
            None
        };

        Ok(ManifestScope {
            manifest_file: manifest_file.clone(),
            bound_predicates,
            object_cache: self.object_cache.clone(),
            snapshot_schema: self.snapshot_schema.clone(),
            field_ids: self.field_ids.clone(),
            expression_evaluator_cache: self.expression_evaluator_cache.clone(),
            delete_file_index,
            case_sensitive: self.case_sensitive,
            prune_counts: Arc::clone(&self.prune_counts),
            residual_evaluator,
            partition_spec,
            partition_type_union,
            name_mapping: self.name_mapping.clone(),
        })
    }

    pub(crate) async fn try_for_each_data_file<F>(&self, mut f: F) -> Result<bool>
    where F: FnMut(&DataFile) -> Result<bool> {
        let manifest_list = self.get_manifest_list().await?;
        for manifest_file in manifest_list.entries() {
            if manifest_file.content != ManifestContentType::Data {
                continue;
            }

            let bound_predicates = if self.predicate.is_some() {
                let partition_bound_predicate = self.get_partition_filter(manifest_file)?;
                if !self
                    .manifest_evaluator_cache
                    .get(
                        manifest_file.partition_spec_id,
                        partition_bound_predicate.clone(),
                    )
                    .eval(manifest_file)?
                {
                    continue;
                }
                Some(BoundPredicates {
                    partition_bound_predicate,
                    snapshot_bound_predicate: self.snapshot_bound_predicate.clone().ok_or(
                        Error::new(
                            ErrorKind::Unexpected,
                            "Expected a snapshot-bound predicate but none present",
                        ),
                    )?,
                })
            } else {
                None
            };

            let manifest = self
                .object_cache
                .get_manifest(manifest_file, Some(self.snapshot_schema.clone()))
                .await?;
            let partition_type = self
                .table_metadata
                .partition_spec_by_id(manifest_file.partition_spec_id)
                .and_then(|spec| spec.partition_type(&self.snapshot_schema).ok());

            for manifest_entry in manifest.entries() {
                let manifest_entry =
                    ManifestEntry::with_promoted_partition(manifest_entry, partition_type.as_ref());
                if survives_plan_filter(
                    &manifest_entry,
                    manifest_file.partition_spec_id,
                    bound_predicates.as_ref(),
                    &self.expression_evaluator_cache,
                    None,
                )? && !f(manifest_entry.data_file())?
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}
