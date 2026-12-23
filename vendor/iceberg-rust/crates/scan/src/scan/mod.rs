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

//! Table scan api.

mod batch;
pub mod bin_pack;
mod cache;
use cache::*;
pub mod context;
use context::*;
pub mod incremental;
pub use batch::*;
pub use incremental::*;
#[cfg(test)]
mod container_null_tests;
mod metrics_collector;
mod partition_work;
#[cfg(test)]
pub mod partitioning_fixtures;
mod task_group;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use futures::channel::mpsc::{Sender, channel};
use futures::stream::BoxStream;
use futures::{SinkExt, StreamExt, TryStreamExt};
pub use partition_work::*;
use repark_iceberg_format::expr::{Bind, BoundPredicate, Predicate};
use repark_iceberg_format::metadata_columns::{get_metadata_field_id, is_metadata_column_name};
use repark_iceberg_format::spec::{
    DataContentType, DataFileFormat, ManifestContentType, SnapshotRef,
};
use repark_iceberg_io::FileIO;
use repark_iceberg_read::arrow::{ArrowReaderBuilder, TableFooterCache};
use repark_iceberg_read::runtime::spawn;
pub use repark_iceberg_read::scan::task::*;
pub use task_group::*;

use crate::delete_file_index::DeleteFileIndex;
use crate::events::{self, ScanEvent};
use crate::metrics::{MetricsReport, MetricsReporter, ScanReport, TimeUnit, TimerResult};
use crate::scan::metrics_collector::ScanMetricsCollector;

/// True when `offsets` is strictly ascending (each value > previous). Used to gate within-file
/// expand so we only take the offsets-aware split branch, never fixed-size windows.
fn is_strictly_ascending_offsets(offsets: &[i64]) -> bool {
    offsets.windows(2).all(|w| w[1] > w[0])
}
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_read::utils::available_parallelism;

use crate::table::Table;

/// A stream of [`CombinedScanTask`]s — the output of [`TableScan::plan_tasks`].
pub type CombinedScanTaskStream = BoxStream<'static, Result<CombinedScanTask>>;

/// Java `TableProperties.SPLIT_SIZE` — the per-bin split target in bytes.
pub(crate) const PROPERTY_SPLIT_SIZE: &str = "read.split.target-size";
/// Java `TableProperties.SPLIT_SIZE_DEFAULT` — 128 MiB.
pub(crate) const PROPERTY_SPLIT_SIZE_DEFAULT: u64 = 134_217_728;
/// Java `TableProperties.SPLIT_LOOKBACK` — the max number of simultaneously-open bins.
pub(crate) const PROPERTY_SPLIT_LOOKBACK: &str = "read.split.planning-lookback";
/// Java `TableProperties.SPLIT_LOOKBACK_DEFAULT` — 10.
pub const PROPERTY_SPLIT_LOOKBACK_DEFAULT: usize = 10;
/// Java `TableProperties.SPLIT_OPEN_FILE_COST` — the per-open cost in bytes used in the weight floor.
pub(crate) const PROPERTY_SPLIT_OPEN_FILE_COST: &str = "read.split.open-file-cost";
/// Java `TableProperties.SPLIT_OPEN_FILE_COST_DEFAULT` — 4 MiB.
pub(crate) const PROPERTY_SPLIT_OPEN_FILE_COST_DEFAULT: u64 = 4_194_304;

/// Builder to create table scan.
pub struct TableScanBuilder<'a> {
    table: &'a Table,
    // Defaults to none which means select all columns
    column_names: Option<Vec<String>>,
    snapshot_id: Option<i64>,
    snapshot_ref: Option<String>,
    project_current_schema: bool,
    batch_size: Option<usize>,
    case_sensitive: bool,
    filter: Option<Predicate>,
    /// When true, [`filter`](Self::filter) prunes files and manifests only. A surviving file
    /// returns every row, because no residual reaches [`FileScanTask`]. Copy-on-write MERGE
    /// target scans need this, to keep co-located survivor rows.
    file_prune_only: bool,
    concurrency_limit_data_files: usize,
    concurrency_limit_manifest_entries: usize,
    concurrency_limit_manifest_files: usize,
    row_group_filtering_enabled: bool,
    row_selection_enabled: bool,
    /// When true, and the data-file concurrency limit exceeds 1, [`TableScan::to_arrow`] expands
    /// a whole-file task carrying `split_offsets` into per-row-group sub-tasks, so one data file
    /// issues parallel ranged GETs. A `_pos` projection disables it, because absolute ordinals
    /// need a whole-file sequential decode.
    within_file_read_parallelism: bool,
    /// Override for Parquet coalesced range-fetch concurrency (column-chunk / footer ranges).
    /// `None` ⇒ ArrowReader default (10).
    range_fetch_concurrency: Option<usize>,
    /// Override for Parquet nearby-range coalesce threshold in bytes. `None` ⇒ default 1 MiB.
    range_coalesce_bytes: Option<u64>,
    metrics_reporter: Option<Arc<dyn MetricsReporter>>,
    /// Scan-time OVERRIDE for the split target size (Java `TableScanContext.option(SPLIT_SIZE)`).
    /// `None` ⇒ fall back to the table property then the Java default at [`plan_tasks`] time.
    split_size: Option<u64>,
    /// Scan-time OVERRIDE for the split planning lookback (Java
    /// `TableScanContext.option(SPLIT_LOOKBACK)`).
    split_lookback: Option<usize>,
    /// Scan-time OVERRIDE for the split open-file cost (Java
    /// `TableScanContext.option(SPLIT_OPEN_FILE_COST)`).
    split_open_file_cost: Option<u64>,
}

impl<'a> TableScanBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        let num_cpus = available_parallelism().get();

        Self {
            table,
            column_names: None,
            snapshot_id: None,
            snapshot_ref: None,
            project_current_schema: false,
            batch_size: None,
            case_sensitive: true,
            filter: None,
            file_prune_only: false,
            concurrency_limit_data_files: num_cpus,
            concurrency_limit_manifest_entries: num_cpus,
            concurrency_limit_manifest_files: num_cpus,
            row_group_filtering_enabled: true,
            row_selection_enabled: false,
            within_file_read_parallelism: true,
            range_fetch_concurrency: None,
            range_coalesce_bytes: None,
            metrics_reporter: None,
            split_size: None,
            split_lookback: None,
            split_open_file_cost: None,
        }
    }

    /// Overrides the split target size (bytes) used by [`TableScan::plan_tasks`], mirroring Java's
    /// scan-time `option(TableProperties.SPLIT_SIZE, ...)`.
    ///
    /// When unset, [`plan_tasks`](TableScan::plan_tasks) reads `read.split.target-size`,
    /// defaulting to 128 MiB. The override wins over the property, which wins over the default.
    pub fn with_split_size(mut self, split_size: u64) -> Self {
        self.split_size = Some(split_size);
        self
    }

    /// Overrides the split planning lookback (the max number of simultaneously-open bins) used by
    /// [`TableScan::plan_tasks`], mirroring Java's `option(TableProperties.SPLIT_LOOKBACK, ...)`.
    ///
    /// When unset, [`plan_tasks`](TableScan::plan_tasks) reads `read.split.planning-lookback`,
    /// defaulting to 10 (Java `SPLIT_LOOKBACK_DEFAULT`).
    pub fn with_split_lookback(mut self, split_lookback: usize) -> Self {
        self.split_lookback = Some(split_lookback);
        self
    }

    /// Overrides the per-open file cost (bytes) used in the bin-packing weight floor by
    /// [`TableScan::plan_tasks`], mirroring Java's `option(TableProperties.SPLIT_OPEN_FILE_COST, ...)`.
    ///
    /// When unset, [`plan_tasks`](TableScan::plan_tasks) reads `read.split.open-file-cost`,
    /// defaulting to 4 MiB (Java `SPLIT_OPEN_FILE_COST_DEFAULT`).
    pub fn with_split_open_file_cost(mut self, split_open_file_cost: u64) -> Self {
        self.split_open_file_cost = Some(split_open_file_cost);
        self
    }

    /// Sets the desired size of batches in the response
    /// to something other than the default
    pub fn with_batch_size(mut self, batch_size: Option<usize>) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Sets the scan's case sensitivity
    pub fn with_case_sensitive(mut self, case_sensitive: bool) -> Self {
        self.case_sensitive = case_sensitive;
        self
    }

    /// Specifies a predicate to use as a filter The predicate prunes manifests and files at plan
    /// time, and stays as a residual row filter on each surviving [`FileScanTask`]. Matches Java
    /// `Scan.filter`. The residual drops co-located non-matching rows inside a surviving file.
    pub fn with_filter(mut self, predicate: Predicate) -> Self {
        // calls rewrite_not to remove Not nodes, which must be absent
        // when applying the manifest evaluator
        self.filter = Some(predicate.rewrite_not());
        self.file_prune_only = false;
        self
    }

    /// Specifies a predicate used **only** for planning-time file / manifest pruning. Pruning works
    /// as in [`with_filter`](Self::with_filter), but a surviving file returns every row. No
    /// residual reaches [`FileScanTask`], so no row filter and no row-group filter runs.
    pub fn with_file_prune_only(mut self, predicate: Predicate) -> Self {
        self.filter = Some(predicate.rewrite_not());
        self.file_prune_only = true;
        self
    }

    /// Select all columns.
    pub fn select_all(mut self) -> Self {
        self.column_names = None;
        self
    }

    /// Select empty columns.
    pub fn select_empty(mut self) -> Self {
        self.column_names = Some(vec![]);
        self
    }

    /// Select some columns of the table.
    pub fn select(mut self, column_names: impl IntoIterator<Item = impl ToString>) -> Self {
        self.column_names = Some(
            column_names
                .into_iter()
                .map(|item| item.to_string())
                .collect(),
        );
        self
    }

    /// Set the snapshot to scan. When not set, it uses current snapshot.
    pub fn snapshot_id(mut self, snapshot_id: i64) -> Self {
        self.snapshot_id = Some(snapshot_id);
        self
    }

    /// Scan the pinned snapshot's files under the table's current schema.
    pub fn project_current_schema(mut self) -> Self {
        self.project_current_schema = true;
        self
    }

    /// Returns the [`Table`] this builder scans. Used by the [`BatchScan`](crate::scan::BatchScan)
    /// adapter to resolve `as_of_time` over the table's snapshot log before pinning the snapshot
    /// id via [`snapshot_id`](Self::snapshot_id).
    pub(crate) fn table(&self) -> &Table {
        self.table
    }

    /// Scan the snapshot a branch or tag points to (`"main"` pins nothing).
    /// [`build`](Self::build) rejects an unknown name and a clashing [`snapshot_id`](Self::snapshot_id).
    pub fn use_ref(mut self, ref_name: impl Into<String>) -> Self {
        let ref_name = ref_name.into();
        self.snapshot_ref =
            (ref_name != repark_iceberg_format::spec::MAIN_BRANCH).then_some(ref_name);
        self
    }

    /// Sets the concurrency limit for both manifest files and manifest
    /// entries for this scan
    pub fn with_concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit_manifest_files = limit;
        self.concurrency_limit_manifest_entries = limit;
        self.concurrency_limit_data_files = limit;
        self
    }

    /// Sets the data file concurrency limit for this scan
    pub fn with_data_file_concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit_data_files = limit;
        self
    }

    /// Enable or disable within-file read parallelism for [`TableScan::to_arrow`]. When enabled,
    /// and the data-file concurrency limit exceeds 1, a whole-file task that carries row-group
    /// `split_offsets` expands into per-offset sub-tasks. They read under the same concurrency
    /// budget as cross-file tasks.
    pub fn with_within_file_read_parallelism(mut self, enabled: bool) -> Self {
        self.within_file_read_parallelism = enabled;
        self
    }

    /// Sets how many coalesced Parquet byte-ranges may be fetched concurrently inside one open
    /// file (column chunks / footer). Defaults to the Arrow reader default (10) when unset.
    pub fn with_range_fetch_concurrency(mut self, concurrency: usize) -> Self {
        self.range_fetch_concurrency = Some(concurrency);
        self
    }

    /// Sets the gap threshold (bytes) for merging nearby Parquet byte-ranges into one request.
    /// Defaults to 1 MiB when unset.
    pub fn with_range_coalesce_bytes(mut self, bytes: u64) -> Self {
        self.range_coalesce_bytes = Some(bytes);
        self
    }

    /// Sets the manifest entry concurrency limit for this scan
    pub fn with_manifest_entry_concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit_manifest_entries = limit;
        self
    }

    /// Enable or disable row-group filtering. When enabled, a read with a filter predicate skips
    /// each Parquet row group whose metadata cannot match.
    ///
    /// Default on. It usually improves performance and rarely hurts it.
    pub fn with_row_group_filtering_enabled(mut self, row_group_filtering_enabled: bool) -> Self {
        self.row_group_filtering_enabled = row_group_filtering_enabled;
        self
    }

    /// Enable or disable row selection. When enabled, a read with a filter predicate parses the
    /// page index of each surviving row group, and skips row ranges the page statistics exclude.
    ///
    /// Default off. Parsing the page index can cost more than the rows it saves. Tune the table's
    /// partitioning, sorting, row-group size, page size and page row limit before you enable it.
    pub fn with_row_selection_enabled(mut self, row_selection_enabled: bool) -> Self {
        self.row_selection_enabled = row_selection_enabled;
        self
    }

    /// Configures a [`MetricsReporter`] to receive a [`ScanReport`] once the
    /// [`FileScanTask`] stream is fully consumed. Mirrors Java
    /// `TableScanContext.metricsReporter`.
    ///
    /// Opt-in. Without a reporter, planning installs no collector, no timer and no stream
    /// wrapper, so the scan path stays un-instrumented.
    pub fn with_metrics_reporter(mut self, reporter: Arc<dyn MetricsReporter>) -> Self {
        self.metrics_reporter = Some(reporter);
        self
    }

    /// Resolves the split planning config at `build` time, as Java `BaseScan` does. Read the
    /// table property, then let the scan-time override for the same key win.
    ///
    /// [`plan_tasks`](TableScan::plan_tasks) validates the result, as Java does.
    fn resolve_split_config(&self) -> SplitConfig {
        let props = self.table.metadata().properties();

        let split_size = self.split_size.unwrap_or_else(|| {
            props
                .get(PROPERTY_SPLIT_SIZE)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(PROPERTY_SPLIT_SIZE_DEFAULT)
        });
        let split_lookback = self.split_lookback.unwrap_or_else(|| {
            props
                .get(PROPERTY_SPLIT_LOOKBACK)
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(PROPERTY_SPLIT_LOOKBACK_DEFAULT)
        });
        let split_open_file_cost = self.split_open_file_cost.unwrap_or_else(|| {
            props
                .get(PROPERTY_SPLIT_OPEN_FILE_COST)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(PROPERTY_SPLIT_OPEN_FILE_COST_DEFAULT)
        });

        SplitConfig {
            split_size,
            split_lookback,
            split_open_file_cost,
        }
    }

    /// Build the table scan.
    pub fn build(mut self) -> Result<TableScan> {
        let split_config = self.resolve_split_config();

        // Capture the table name once, for the `ScanEvent` fired at plan time (Java
        // `SnapshotScan` reads `table().name()`). Captured here so both the snapshotless and
        // the normal `TableScan` carry it.
        let table_name = self.table.identifier().to_string();

        // Resolve a branch or tag reference to a snapshot id, as Java `SnapshotScan.useRef`
        // does. A ref together with a snapshot id is a contradiction, and an unknown ref name is
        // an error. `"main"` resolves to the current snapshot.
        let snapshot_id = match (self.snapshot_id, self.snapshot_ref.as_ref()) {
            (Some(_), Some(ref_name)) => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Cannot scan using both a ref ('{ref_name}') and a snapshot id at the same time"
                    ),
                ));
            }
            (None, Some(ref_name)) => {
                let snapshot = self
                    .table
                    .metadata()
                    .snapshot_for_ref(ref_name)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::DataInvalid,
                            format!("snapshot ref '{ref_name}' not found"),
                        )
                    })?;
                Some(snapshot.snapshot_id())
            }
            (snapshot_id, None) => snapshot_id,
        };

        let snapshot = match snapshot_id {
            Some(snapshot_id) => self
                .table
                .metadata()
                .snapshot_by_id(snapshot_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!("Snapshot with id {snapshot_id} not found"),
                    )
                })?
                .clone(),
            None => {
                let Some(current_snapshot_id) = self.table.metadata().current_snapshot() else {
                    // No snapshot means an empty scan. Java returns early, before its timer and
                    // report block, so a snapshotless table emits no `ScanReport`. `metrics:
                    // None` matches that.
                    return Ok(self.assemble_scan(None, None, split_config, table_name));
                };
                current_snapshot_id.clone()
            }
        };

        let pinned = self.snapshot_id.is_some() || self.snapshot_ref.is_some();
        let schema = if pinned && !self.project_current_schema {
            snapshot.schema(self.table.metadata())?
        } else {
            self.table.metadata().current_schema().clone()
        };

        let mut field_ids = vec![];
        let column_names = self.column_names.clone().unwrap_or_else(|| {
            schema
                .as_struct()
                .fields()
                .iter()
                .map(|f| f.name.clone())
                .collect()
        });

        for column_name in column_names.iter() {
            if let Some(field_id) = schema.field_id_by_name(column_name) {
                schema
                    .as_struct()
                    .field_by_id(field_id)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::FeatureUnsupported,
                            format!(
                            "Column {column_name} is not a direct child of schema but a nested field, which is not supported now. Schema: {schema}"
                        ),
                    )
                })?;

                field_ids.push(field_id);
                continue;
            }

            // Handle metadata columns (like "_file")
            if is_metadata_column_name(column_name) {
                field_ids.push(get_metadata_field_id(column_name)?);
                continue;
            }

            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Column {column_name} not found in table. Schema: {schema}"),
            ));
        }

        let snapshot_bound_predicate = if let Some(ref predicates) = self.filter {
            // Bind with the builder's case sensitivity. `PlanContext` already rebinds the
            // partition filter that way, so a hardcoded `true` here made
            // `InclusiveMetricsEvaluator` disagree with the partition prune.
            Some(predicates.bind(schema.clone(), self.case_sensitive)?)
        } else {
            None
        };

        // Build the metrics context only when a reporter is configured, so the un-instrumented
        // scan path stays unchanged. The inputs mirror what Java `SnapshotScan.planFiles` reads
        // to build its `ImmutableScanReport`.
        let field_ids = Arc::new(field_ids);
        let metrics = self.metrics_reporter.clone().map(|reporter| {
            let projected_field_names = field_ids
                .iter()
                .map(|field_id| {
                    schema
                        .name_by_field_id(*field_id)
                        .unwrap_or_default()
                        .to_string()
                })
                .collect();
            ScanMetricsContext {
                reporter,
                collector: Arc::new(ScanMetricsCollector::new()),
                table_name: self.table.identifier().to_string(),
                snapshot_id: snapshot.snapshot_id(),
                schema_id: schema.schema_id(),
                projected_field_ids: field_ids.to_vec(),
                projected_field_names,
                filter: self.filter.clone().unwrap_or(Predicate::AlwaysTrue),
            }
        });

        // Parse the table's default name mapping once per plan. Every `FileScanTask` shares the
        // `Arc`, so the arrow reader can resolve field ids by name for an id-less data file. An
        // unparsable value is a loud typed error that names the property.
        let name_mapping = parse_name_mapping(self.table.metadata())?;

        let plan_context = PlanContext {
            snapshot,
            table_metadata: self.table.metadata_ref(),
            snapshot_schema: schema,
            case_sensitive: self.case_sensitive,
            predicate: self.filter.take().map(Arc::new),
            snapshot_bound_predicate: snapshot_bound_predicate.map(Arc::new),
            // File-prune-only scans keep plan-time pruning but skip residual attachment so
            // co-located survivors remain (COW MERGE). Default `with_filter` applies residuals.
            apply_residual_filter: !self.file_prune_only,
            object_cache: self.table.object_cache(),
            field_ids,
            name_mapping,
            partition_filter_cache: Arc::new(PartitionFilterCache::new()),
            manifest_evaluator_cache: Arc::new(ManifestEvaluatorCache::new()),
            expression_evaluator_cache: Arc::new(ExpressionEvaluatorCache::new()),
            metrics_collector: metrics.as_ref().map(|context| context.collector.clone()),
        };

        Ok(self.assemble_scan(Some(plan_context), metrics, split_config, table_name))
    }

    fn assemble_scan(
        &self,
        plan_context: Option<PlanContext>,
        metrics: Option<ScanMetricsContext>,
        split_config: SplitConfig,
        table_name: String,
    ) -> TableScan {
        TableScan {
            batch_size: self.batch_size,
            column_names: self.column_names.clone(),
            file_io: self.table.file_io().clone(),
            plan_context,
            table_name,
            concurrency_limit_data_files: self.concurrency_limit_data_files,
            concurrency_limit_manifest_entries: self.concurrency_limit_manifest_entries,
            concurrency_limit_manifest_files: self.concurrency_limit_manifest_files,
            row_group_filtering_enabled: self.row_group_filtering_enabled,
            row_selection_enabled: self.row_selection_enabled,
            within_file_read_parallelism: self.within_file_read_parallelism,
            range_fetch_concurrency: self.range_fetch_concurrency,
            range_coalesce_bytes: self.range_coalesce_bytes,
            metrics,
            split_config,
            footer_cache: self.table.footer_cache(),
        }
    }
}

/// The resolved split planning config — Java `BaseScan.targetSplitSize` / `splitLookback` /
/// `splitOpenFileCost`. Captured once at [`build`](TableScanBuilder::build) time so
/// [`TableScan::plan_tasks`] is a pure function of the captured config.
#[derive(Debug, Clone, Copy)]
struct SplitConfig {
    split_size: u64,
    split_lookback: usize,
    split_open_file_cost: u64,
}

/// Table scan.
#[derive(Debug)]
pub struct TableScan {
    /// A [PlanContext], if this table has at least one snapshot, otherwise None.
    ///
    /// If this is None, then the scan contains no rows.
    plan_context: Option<PlanContext>,
    /// The fully-qualified table name, captured at [`build`](TableScanBuilder::build) time.
    /// [`plan_files`] needs it for the [`ScanEvent`], and `TableScan` does not hold the `Table`.
    table_name: String,
    batch_size: Option<usize>,
    file_io: FileIO,
    column_names: Option<Vec<String>>,
    /// The maximum number of manifest files that will be
    /// retrieved from [`FileIO`] concurrently
    concurrency_limit_manifest_files: usize,

    /// The maximum number of [`ManifestEntry`]s that will
    /// be processed in parallel
    concurrency_limit_manifest_entries: usize,

    /// The maximum number of [`ManifestEntry`]s that will
    /// be processed in parallel
    concurrency_limit_data_files: usize,

    row_group_filtering_enabled: bool,
    row_selection_enabled: bool,
    within_file_read_parallelism: bool,
    range_fetch_concurrency: Option<usize>,
    range_coalesce_bytes: Option<u64>,

    /// Everything needed to collect and emit a [`ScanReport`], present only when the scan
    /// opted in via [`TableScanBuilder::with_metrics_reporter`] AND the table has a
    /// snapshot to scan. `None` ⇒ no metrics are collected and `plan_files` is unchanged.
    metrics: Option<ScanMetricsContext>,

    /// The resolved split planning config (target / lookback / open-file-cost) used by
    /// [`Self::plan_tasks`]. Captured at [`build`](TableScanBuilder::build) time; never consulted by
    /// [`Self::plan_files`] (whose path is byte-unchanged).
    split_config: SplitConfig,
    pub footer_cache: Option<TableFooterCache>,
}

/// The reporter, the shared counter collector, and the immutable inputs needed to build a
/// [`ScanReport`] at stream-completion time. Bundled so the opt-in is one `Option` on
/// [`TableScan`]. When it is `None`, [`TableScan::plan_files`] installs no collector, no timer and
/// no stream wrapper.
#[derive(Clone)]
struct ScanMetricsContext {
    reporter: Arc<dyn MetricsReporter>,
    collector: Arc<ScanMetricsCollector>,
    table_name: String,
    snapshot_id: i64,
    schema_id: i32,
    projected_field_ids: Vec<i32>,
    projected_field_names: Vec<String>,
    filter: Predicate,
}

// `dyn MetricsReporter` is not `Debug`, so derive cannot apply to `ScanMetricsContext`
// (and `TableScan` derives `Debug`). Render the report inputs and elide the reporter +
// the live collector.
impl std::fmt::Debug for ScanMetricsContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanMetricsContext")
            .field("table_name", &self.table_name)
            .field("snapshot_id", &self.snapshot_id)
            .field("schema_id", &self.schema_id)
            .field("projected_field_ids", &self.projected_field_ids)
            .field("projected_field_names", &self.projected_field_names)
            .field("filter", &self.filter)
            .finish_non_exhaustive()
    }
}

impl TableScan {
    /// Returns a stream of [`FileScanTask`]s.
    pub async fn plan_files(&self) -> Result<FileScanTaskStream> {
        let Some(plan_context) = self.plan_context.as_ref() else {
            return Ok(Box::pin(futures::stream::empty()));
        };

        // Fire the `ScanEvent`, as Java does before it plans. It sits after the snapshotless
        // guard, so an empty scan fires nothing. The filter is the UNBOUND row filter, matching
        // Java. Like Java, the call is unguarded: a panicking listener propagates out.
        events::notify_all(&ScanEvent::new(
            self.table_name.clone(),
            plan_context.snapshot.snapshot_id(),
            plan_context
                .predicate
                .as_ref()
                .map(|p| p.as_ref().clone())
                .unwrap_or(Predicate::AlwaysTrue),
            plan_context.snapshot_schema.clone(),
        ));

        // Start the planning timer only when metrics are enabled, as Java does. `None` here
        // leaves everything below un-instrumented.
        let planning_started_at = self.metrics.as_ref().map(|_| Instant::now());

        let concurrency_limit_manifest_files = self.concurrency_limit_manifest_files;
        let concurrency_limit_manifest_entries = self.concurrency_limit_manifest_entries;

        // used to stream ManifestEntryContexts between stages of the file plan operation
        let (manifest_entry_data_ctx_tx, manifest_entry_data_ctx_rx) =
            channel(concurrency_limit_manifest_files);
        let (manifest_entry_delete_ctx_tx, manifest_entry_delete_ctx_rx) =
            channel(concurrency_limit_manifest_files);

        // used to stream the results back to the caller
        let (file_scan_task_tx, file_scan_task_rx) = channel(concurrency_limit_manifest_entries);

        let (delete_file_idx, delete_file_tx) = DeleteFileIndex::new();

        let manifest_list = plan_context.get_manifest_list().await?;

        // Count the manifest-list entries by content type, as Java `DataTableScan.doPlanFiles`
        // does. A no-op when no collector is configured.
        if let Some(metrics) = self.metrics.as_ref() {
            let (data_manifests, delete_manifests) =
                manifest_list
                    .entries()
                    .iter()
                    .fold((0i64, 0i64), |(data, deletes), entry| match entry.content {
                        ManifestContentType::Data => (data + 1, deletes),
                        ManifestContentType::Deletes => (data, deletes + 1),
                    });
            metrics
                .collector
                .add_total_manifests(data_manifests, delete_manifests);
        }

        // get the [`ManifestFile`]s from the [`ManifestList`], filtering out any
        // whose partitions cannot match this
        // scan's filter
        let manifest_file_contexts = plan_context.build_manifest_file_contexts(
            manifest_list,
            manifest_entry_data_ctx_tx,
            delete_file_idx.clone(),
            manifest_entry_delete_ctx_tx,
        )?;

        let mut channel_for_manifest_error = file_scan_task_tx.clone();

        // Concurrently load all [`Manifest`]s and stream their [`ManifestEntry`]s
        spawn(async move {
            let result = futures::stream::iter(manifest_file_contexts)
                .try_for_each_concurrent(concurrency_limit_manifest_files, |ctx| async move {
                    ctx.fetch_manifest_and_stream_manifest_entries().await
                })
                .await;

            if let Err(error) = result {
                let _ = channel_for_manifest_error.send(Err(error)).await;
            }
        });

        let mut channel_for_data_manifest_entry_error = file_scan_task_tx.clone();
        let mut channel_for_delete_manifest_entry_error = file_scan_task_tx.clone();

        // Process the delete and data entry streams concurrently. No barrier is needed:
        // `get_deletes_for_data_file` parks on `Notify` until the index publishes.
        //
        // A delete-entry error must FAIL the index. A partial delete set published as
        // `Populated` would silently resurrect rows. `tx_keepalive` holds the delete channel
        // open past the error check, so `mark_failed` lands while the state is `Populating`.
        let delete_index_for_failure = delete_file_idx.clone();
        let tx_keepalive = delete_file_tx.clone();
        spawn(async move {
            let result = manifest_entry_delete_ctx_rx
                .map(|me_ctx| Ok((me_ctx, delete_file_tx.clone())))
                .try_for_each_concurrent(
                    concurrency_limit_manifest_entries,
                    |(manifest_entry_context, tx)| async move {
                        Self::process_delete_manifest_entry(manifest_entry_context, tx).await
                    },
                )
                .await;

            if let Err(error) = result {
                // Order matters: mark BEFORE dropping the keepalive sender (see above).
                delete_index_for_failure
                    .mark_failed(&format!("delete manifest entry processing failed: {error}"));
                drop(tx_keepalive);
                let _ = channel_for_delete_manifest_entry_error
                    .send(Err(error))
                    .await;
            } else {
                drop(tx_keepalive);
            }
        });

        // Process the data file [`ManifestEntry`] stream in parallel (inline under concurrent
        // limit). Data entries that reach `into_file_scan_task` park on the delete index until
        // it is populated — concurrent with the delete-entry processor above.
        spawn(async move {
            let result = manifest_entry_data_ctx_rx
                .map(|me_ctx| Ok((me_ctx, file_scan_task_tx.clone())))
                .try_for_each_concurrent(
                    concurrency_limit_manifest_entries,
                    |(manifest_entry_context, tx)| async move {
                        Self::process_data_manifest_entry(manifest_entry_context, tx).await
                    },
                )
                .await;

            if let Err(error) = result {
                let _ = channel_for_data_manifest_entry_error.send(Err(error)).await;
            }
        });

        // With metrics on, wrap the stream so each task is counted as it is yielded, and one
        // `ScanReport` is emitted at exhaustion. Java does both the same way. Without metrics,
        // return the inner stream verbatim.
        match (self.metrics.clone(), planning_started_at) {
            (Some(metrics), Some(planning_started_at)) => {
                Ok(Box::pin(MetricsReportingFileScanTaskStream::new(
                    file_scan_task_rx,
                    metrics,
                    planning_started_at,
                )))
            }
            _ => Ok(file_scan_task_rx.boxed()),
        }
    }

    /// Plans the scan into split and bin-packed [`CombinedScanTask`] groups. Ports Java
    /// `Scan.planTasks()`. This layer drives [`plan_files`](Self::plan_files) unchanged, splits
    /// each task at the build-time [`SplitConfig`] target, then packs with `largestBinFirst`.
    pub async fn plan_tasks(&self) -> Result<CombinedScanTaskStream> {
        let SplitConfig {
            split_size,
            split_lookback,
            split_open_file_cost,
        } = self.split_config;

        // Java `TableScanUtil.validatePlanningArguments`: target > 0, lookback > 0,
        // open-file-cost >= 0 (a `u64` is always >= 0). A misconfiguration is a hard error.
        if split_size == 0 {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Split size must be > 0: {split_size}"),
            ));
        }
        if split_lookback == 0 {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Split planning lookback must be > 0: {split_lookback}"),
            ));
        }

        // Drive plan_files() UNCHANGED and collect its tasks in arrival order (the packer is
        // order-sensitive; Java drives the bin-packer over the in-order splitFiles(planFiles())).
        let file_scan_tasks: Vec<FileScanTask> = self.plan_files().await?.try_collect().await?;

        // Fork-local: a scan projecting `_pos` or `_row_id` must not be split. Both read paths
        // number rows from zero over the whole file, so they reject every ranged task. Splitting
        // here would turn a working scan into a total outage. The cost is parallelism, never rows.
        //
        // `FileScanTask::split` branch (1c) carries the same rule, so this guard looks redundant.
        // It stays because it reads the SCAN's projection, which is the authority here.
        let projects_pos = {
            use repark_iceberg_format::metadata_columns::{
                RESERVED_FIELD_ID_POS, RESERVED_FIELD_ID_ROW_ID,
            };
            self.plan_context
                .as_ref()
                .map(|ctx| {
                    ctx.field_ids.contains(&RESERVED_FIELD_ID_POS)
                        || ctx.field_ids.contains(&RESERVED_FIELD_ID_ROW_ID)
                })
                .unwrap_or(false)
        };

        // splitFiles: expand each whole-file task into its target-sized sub-tasks, preserving
        // arrival order (Java `FluentIterable.transformAndConcat`).
        let mut split_tasks: Vec<FileScanTask> = Vec::with_capacity(file_scan_tasks.len());
        for task in file_scan_tasks {
            if projects_pos {
                split_tasks.push(task);
            } else {
                split_tasks.extend(task.split(split_size)?);
            }
        }

        // Bin-pack with largestBinFirst = true (the planTasks path). The weight is the
        // FileScanTask weight under this scan's open-file cost.
        let groups: Vec<CombinedScanTask> = bin_pack::PackingIterator::new(
            split_tasks.into_iter(),
            split_size,
            split_lookback,
            true,
            move |task: &FileScanTask| task.weight(split_open_file_cost),
        )
        .map(CombinedScanTask::new)
        .collect();

        Ok(Box::pin(futures::stream::iter(groups.into_iter().map(Ok))))
    }

    /// Returns an [`ArrowRecordBatchStream`].
    ///
    /// With [`within_file_read_parallelism`](TableScanBuilder::with_within_file_read_parallelism)
    /// on, a concurrency limit above 1, and no `_pos` projection, a whole-file task carrying
    /// `split_offsets` expands into per-row-group sub-tasks. One multi-row-group file then issues
    /// several ranged GETs in parallel.
    pub async fn to_arrow(&self) -> Result<ArrowRecordBatchStream> {
        let tasks = self.plan_files().await?;
        let tasks = self.expand_within_file_parallel_tasks(tasks)?;
        self.configure_reader(ArrowReaderBuilder::new(self.file_io.clone()))
            .build()
            .read(tasks)
    }

    /// Expand whole-file tasks into per-`split_offsets` sub-tasks for concurrent within-file
    /// reads when enabled. No-op when concurrency is 1, the feature is off, or the scan
    /// projects `_pos` (absolute ordinals require sequential whole-file decode).
    fn expand_within_file_parallel_tasks(
        &self,
        tasks: FileScanTaskStream,
    ) -> Result<FileScanTaskStream> {
        use repark_iceberg_format::metadata_columns::{
            RESERVED_FIELD_ID_POS, RESERVED_FIELD_ID_ROW_ID,
        };

        let enabled = self.within_file_read_parallelism
            && self.concurrency_limit_data_files > 1
            && !self
                .plan_context
                .as_ref()
                .map(|ctx| {
                    // `_row_id` needs whole-file ordinals like `_pos`. Defensive restatement of
                    // `split` branch 1c, as above — removing it leaves the suite green.
                    ctx.field_ids.contains(&RESERVED_FIELD_ID_POS)
                        || ctx.field_ids.contains(&RESERVED_FIELD_ID_ROW_ID)
                })
                .unwrap_or(false);

        if !enabled {
            return Ok(tasks);
        }

        // Offsets-aware split ignores target; any positive value is valid.
        let split_target = self.split_config.split_size.max(1);

        Ok(Box::pin(
            tasks
                .and_then(move |task| async move {
                    // Expand only a whole-file Parquet task whose split offsets are the strictly
                    // ascending row-group grid, so each sub-task covers one row group. The
                    // fixed-size fallback is byte-arbitrary and can leave a sub-task empty. Only
                    // the `split_offsets` conjuncts are load-bearing.
                    let can_expand = task.start == 0
                        && task.data_file_format == DataFileFormat::Parquet
                        && task.split_offsets.as_ref().is_some_and(|offsets| {
                            offsets.len() > 1 && is_strictly_ascending_offsets(offsets)
                        });

                    let subtasks = if can_expand {
                        task.split(split_target)?
                    } else {
                        vec![task]
                    };
                    Ok(futures::stream::iter(subtasks.into_iter().map(Ok)))
                })
                .try_flatten(),
        ))
    }

    /// Returns a reference to the column names of the table scan.
    pub fn column_names(&self) -> Option<&[String]> {
        self.column_names.as_deref()
    }

    /// Returns a reference to the snapshot of the table scan.
    pub fn snapshot(&self) -> Option<&SnapshotRef> {
        self.plan_context.as_ref().map(|x| &x.snapshot)
    }

    pub(crate) fn plan_context(&self) -> Option<&PlanContext> {
        self.plan_context.as_ref()
    }

    async fn process_data_manifest_entry(
        manifest_entry_context: ManifestEntryContext,
        mut file_scan_task_tx: Sender<Result<FileScanTask>>,
    ) -> Result<()> {
        if !manifest_entry_context.survives_plan_filter()? {
            return Ok(());
        }

        // congratulations! the manifest entry has made its way through the
        // entire plan without getting filtered out. Create a corresponding
        // FileScanTask and push it to the result stream
        file_scan_task_tx
            .send(Ok(manifest_entry_context.into_file_scan_task().await?))
            .await?;

        Ok(())
    }

    async fn process_delete_manifest_entry(
        manifest_entry_context: ManifestEntryContext,
        mut delete_file_ctx_tx: Sender<DeleteFileContext>,
    ) -> Result<()> {
        // skip processing this manifest entry if it has been marked as deleted
        if !manifest_entry_context.manifest_entry.is_alive() {
            return Ok(());
        }

        // abort the plan if we encounter a manifest entry that is not for a delete file
        if manifest_entry_context.manifest_entry.content_type() == DataContentType::Data {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "Encountered an entry for a data file in a delete manifest",
            ));
        }

        if let Some(ref bound_predicates) = manifest_entry_context.bound_predicates {
            let expression_evaluator_cache =
                manifest_entry_context.expression_evaluator_cache.as_ref();

            let expression_evaluator = expression_evaluator_cache.get(
                manifest_entry_context.partition_spec_id,
                &bound_predicates.partition_bound_predicate,
            );

            // skip any data file whose partition data indicates that it can't contain
            // any data that matches this scan's filter
            if !expression_evaluator.eval(manifest_entry_context.manifest_entry.data_file())? {
                return Ok(());
            }
        }

        delete_file_ctx_tx
            .send(DeleteFileContext {
                manifest_entry: manifest_entry_context.manifest_entry.clone(),
                partition_spec_id: manifest_entry_context.partition_spec_id,
            })
            .await?;

        Ok(())
    }
}

impl ScanMetricsContext {
    /// Records a single produced [`FileScanTask`] in the collector, mirroring Java
    /// `ScanMetricsUtil.fileTask`: bump `result_data_files`, accumulate the data file's
    /// size, count the task's attached delete files, and accumulate their sizes.
    fn record_task(&self, task: &FileScanTask) {
        let delete_file_size_in_bytes: u64 = task
            .deletes
            .iter()
            .map(|delete| delete.file_size_in_bytes)
            .sum();
        self.collector.record_file_task(
            task.file_size_in_bytes as i64,
            task.deletes.len() as i64,
            delete_file_size_in_bytes as i64,
        );
    }

    /// Snapshots the collector, stamps the planning duration, builds the [`ScanReport`],
    /// and reports it to the configured [`MetricsReporter`] exactly once.
    ///
    /// Mirrors the close hook of Java `SnapshotScan.planFiles`.
    fn emit_report(&self, planning_started_at: Instant) {
        let elapsed = planning_started_at.elapsed();
        let mut scan_metrics = self.collector.snapshot();
        // The timer is reported in nanoseconds with a single timed event, matching Java's
        // `totalPlanningDuration` (a `Timer` declared with `TimeUnit.NANOSECONDS`, one
        // `start()`/`stop()` per scan).
        scan_metrics.total_planning_duration =
            Some(TimerResult::new(TimeUnit::Nanoseconds, elapsed, 1));

        let report = ScanReport {
            table_name: self.table_name.clone(),
            snapshot_id: self.snapshot_id,
            filter: self.filter.clone(),
            schema_id: self.schema_id,
            projected_field_ids: self.projected_field_ids.clone(),
            projected_field_names: self.projected_field_names.clone(),
            scan_metrics,
            metadata: HashMap::new(),
        };

        self.reporter.report(MetricsReport::Scan(report));
    }
}

/// A [`FileScanTaskStream`] that records each yielded task in its collector and reports a
/// single [`ScanReport`] when the inner stream is fully consumed.
///
/// The Rust analogue of Java's `CloseableIterable.whenComplete` in `SnapshotScan.planFiles`.
/// Accounting happens lazily as each task is pulled. The report is emitted exactly once, on
/// stream exhaustion. It is built only when a reporter is configured.
struct MetricsReportingFileScanTaskStream {
    inner: futures::channel::mpsc::Receiver<Result<FileScanTask>>,
    metrics: ScanMetricsContext,
    planning_started_at: Instant,
    /// `true` once the report has been emitted, so exhaustion (or a re-poll after `None`)
    /// reports at most once.
    reported: bool,
}

impl MetricsReportingFileScanTaskStream {
    fn new(
        inner: futures::channel::mpsc::Receiver<Result<FileScanTask>>,
        metrics: ScanMetricsContext,
        planning_started_at: Instant,
    ) -> Self {
        Self {
            inner,
            metrics,
            planning_started_at,
            reported: false,
        }
    }
}

impl futures::Stream for MetricsReportingFileScanTaskStream {
    type Item = Result<FileScanTask>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;

        match self.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(task))) => {
                self.metrics.record_task(&task);
                Poll::Ready(Some(Ok(task)))
            }
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => {
                // Stream fully consumed — emit the single scan report (once).
                if !self.reported {
                    self.reported = true;
                    self.metrics.emit_report(self.planning_started_at);
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Snapshot- and partition-bound predicates shared across a manifest's entries.
///
/// Fields are `Arc` so `create_manifest_file_context` can share the trees without deep-cloning
/// them once per manifest (and once more per entry via the outer `Arc<BoundPredicates>`).
pub(crate) struct BoundPredicates {
    partition_bound_predicate: Arc<BoundPredicate>,
    snapshot_bound_predicate: Arc<BoundPredicate>,
}

#[cfg(test)]
pub mod tests {
    //! shared tests for the table scan API
    #![allow(missing_docs)]

    use std::collections::{BTreeSet, HashMap};
    use std::fs;
    use std::fs::File;
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::{
        Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
        StringArray,
    };
    use futures::{TryStreamExt, stream};
    use minijinja::context;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use repark_iceberg_format::catalog::TableIdent;
    use repark_iceberg_format::expr::{Bind, BoundPredicate, Predicate, Reference};
    use repark_iceberg_format::metadata_columns::RESERVED_COL_NAME_FILE;
    use repark_iceberg_format::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Datum, Literal, ManifestEntry,
        ManifestListWriter, ManifestStatus, ManifestWriterBuilder, NestedField, PartitionSpec,
        PrimitiveType, Schema, SnapshotReference, SnapshotRetention, Struct, StructType,
        TableMetadata, TableProperties, Transform, Type, UnboundPartitionField,
    };
    use repark_iceberg_io::{FileIO, OutputFile};
    use repark_iceberg_read::arrow::ArrowReaderBuilder;
    use repark_iceberg_read::scan::{FileScanTask, FileScanTaskStream};
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::partitioning_fixtures::render_template;
    use crate::metrics::{InMemoryMetricsReporter, MetricUnit, MetricsReport};
    use crate::scan::CombinedScanTask;
    use crate::table::Table;

    /// Decodes a scan-output column to a flat [`Int64Array`], expanding the run-end-encoded
    /// constant array the reader produces for an identity-partitioned column. A plain
    /// `Int64Array` passes through.
    ///
    /// The read tests use it to assert on logical values, whether the column is a partition
    /// constant or read from the data file.
    pub fn decode_int64_column(column: &ArrayRef) -> Int64Array {
        arrow_cast::cast::cast(column, &arrow_schema::DataType::Int64)
            .expect("column is castable to Int64")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cast yields an Int64Array")
            .clone()
    }

    pub struct TableTestFixture {
        pub table_location: String,
        pub table: Table,
    }

    impl TableTestFixture {
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.as_os_str().to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        #[allow(clippy::new_without_default)]
        pub fn new_empty() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_empty_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.as_os_str().to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        pub fn new_unpartitioned() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let mut table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            table_metadata.default_spec = Arc::new(PartitionSpec::unpartition_spec());
            table_metadata.partition_specs.clear();
            table_metadata.default_partition_type = StructType::new(vec![]);
            table_metadata
                .partition_specs
                .insert(0, table_metadata.default_spec.clone());

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        /// An unpartitioned V2 fixture with the `schema.name-mapping.default` property set.
        ///
        /// The base must be unpartitioned, so the reader does not materialize `x` as a partition
        /// constant and bypass the file. Pass invalid JSON to pin the loud-failure path.
        pub fn new_with_name_mapping_property(name_mapping_json: &str) -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let mut table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            // Unpartition (see the doc comment: keep `x` a file column, not a partition constant).
            table_metadata.default_spec = Arc::new(PartitionSpec::unpartition_spec());
            table_metadata.partition_specs.clear();
            table_metadata.default_partition_type = StructType::new(vec![]);
            table_metadata
                .partition_specs
                .insert(0, table_metadata.default_spec.clone());

            // Set the name-mapping property the scan planner parses.
            table_metadata.properties.insert(
                TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.to_string(),
                name_mapping_json.to_string(),
            );

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        /// An unpartitioned fixture whose schema adds the optional float columns `dbl_nan` and
        /// `flt_nan`, for the `is_nan` and `not_nan` pins.
        ///
        /// Unpartitioned, so `x` stays a file column and the new fields need no partition value.
        /// Pair with [`Self::setup_nan_manifest_files`].
        pub fn new_nan_floats() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let mut table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            // Unpartition (same shape as `new_unpartitioned`).
            table_metadata.default_spec = Arc::new(PartitionSpec::unpartition_spec());
            table_metadata.partition_specs.clear();
            table_metadata.default_partition_type = StructType::new(vec![]);
            table_metadata
                .partition_specs
                .insert(0, table_metadata.default_spec.clone());

            // Extend schema 1 (the current schema, referenced by the current snapshot) with the
            // two optional float columns the NaN pins filter on.
            let extended_fields: Vec<_> = table_metadata
                .schemas
                .get(&1)
                .expect("template carries schema id 1")
                .as_struct()
                .fields()
                .iter()
                .cloned()
                .chain([
                    NestedField::optional(9, "dbl_nan", Type::Primitive(PrimitiveType::Double))
                        .into(),
                    NestedField::optional(10, "flt_nan", Type::Primitive(PrimitiveType::Float))
                        .into(),
                ])
                .collect();
            let extended_schema = Arc::new(
                Schema::builder()
                    .with_schema_id(1)
                    .with_fields(extended_fields)
                    .build()
                    .expect("extend fixture schema with float columns"),
            );
            table_metadata.schemas.insert(1, extended_schema);
            table_metadata.last_column_id = 10;

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        /// A fixture partitioned by `truncate(x, 100)` over the same data as [`Self::new`]. It
        /// proves the residual wiring on a non-identity partition. Every row lands in bucket 0.
        pub fn new_truncate_partitioned() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let mut table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            let truncate_spec = Arc::new(
                PartitionSpec::builder(table_metadata.current_schema().clone())
                    .with_spec_id(0)
                    .add_unbound_field(
                        UnboundPartitionField::builder()
                            .source_id(1)
                            .name("x_trunc".to_string())
                            .field_id(1000)
                            .transform(Transform::Truncate(100))
                            .build(),
                    )
                    .unwrap()
                    .build()
                    .unwrap(),
            );
            let partition_type = truncate_spec
                .partition_type(table_metadata.current_schema())
                .unwrap();
            table_metadata.default_spec = truncate_spec.clone();
            table_metadata.default_partition_type = partition_type;
            table_metadata.partition_specs.clear();
            table_metadata.partition_specs.insert(0, truncate_spec);

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        /// Writes a single live data file (1.parquet) in partition
        /// `truncate(x, 100) == 0`, matching the parquet `x` column (`[1; 1024]`).
        /// Companion to [`Self::new_truncate_partitioned`].
        pub async fn setup_truncate_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            let parquet_file_size = self.write_parquet_data_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // truncate(x=1, 100) == 0.
                                .partition(Struct::from_iter([Some(Literal::long(0))]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// A fixture with two partition specs: `identity(x)` (spec 0) and an unpartitioned
        /// default (spec 1). The live data file is written under the non-default spec 0.
        ///
        /// This isolates the file's own spec from the table default. The residual must come from
        /// spec 0. Partition evolution produces exactly this shape.
        pub fn new_with_evolved_default_spec() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let mut table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            // Add an unpartitioned spec (id 1) and make it the DEFAULT, while keeping
            // the template's identity(x) spec (id 0) in the spec map. The live file is
            // written under spec 0 below.
            let unpartitioned_spec = Arc::new(
                PartitionSpec::builder(table_metadata.current_schema().clone())
                    .with_spec_id(1)
                    .build()
                    .unwrap(),
            );
            table_metadata.default_spec = unpartitioned_spec.clone();
            table_metadata.default_partition_type = StructType::new(vec![]);
            table_metadata.partition_specs.insert(1, unpartitioned_spec);

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        /// A fixture with two identity specs over different columns: `identity(x)` (spec 0) and
        /// `identity(y)` (spec 1, the default).
        ///
        /// Pairs with [`Self::setup_two_identity_spec_manifests`]. Each data file sits in its own
        /// manifest under its own spec, so the scan must materialize each file's partition
        /// constant under that file's spec, not under one shared spec.
        pub fn new_with_two_identity_specs() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let mut table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            // Add spec 1 = identity(y) (source_id 2) and make it the default. Spec 0
            // (identity(x)) stays in the spec map for the file written under it.
            let identity_y_spec = Arc::new(
                PartitionSpec::builder(table_metadata.current_schema().clone())
                    .with_spec_id(1)
                    .add_unbound_field(
                        UnboundPartitionField::builder()
                            .source_id(2)
                            .name("y".to_string())
                            .field_id(1000)
                            .transform(Transform::Identity)
                            .build(),
                    )
                    .unwrap()
                    .build()
                    .unwrap(),
            );
            let identity_y_partition_type = identity_y_spec
                .partition_type(table_metadata.current_schema())
                .unwrap();
            table_metadata.default_spec = identity_y_spec.clone();
            table_metadata.default_partition_type = identity_y_partition_type;
            table_metadata.partition_specs.insert(1, identity_y_spec);

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.to_str().unwrap())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        /// Writes two live data files, each in its own manifest under its own spec. Each
        /// partition value differs from the parquet data, so the constant source is observable.
        ///
        /// | File | Spec | Partition | File data |
        /// |---|---|---|---|
        /// | 1.parquet | `identity(x)`, spec 0 | `x == 777` | `x` is `1` |
        /// | 2.parquet | `identity(y)`, spec 1 | `y == 888` | `y` starts at `2` |
        ///
        /// A correct multi-spec scan returns 777 and 888, each under that file's own spec.
        pub async fn setup_two_identity_spec_manifests(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let spec_zero = self
                .table
                .metadata()
                .partition_spec_by_id(0)
                .expect("spec 0 (identity(x)) must exist")
                .clone();
            let spec_one = self
                .table
                .metadata()
                .partition_spec_by_id(1)
                .expect("spec 1 (identity(y)) must exist")
                .clone();

            let parquet_file_size = self.write_parquet_data_files();

            // Manifest A: 1.parquet under spec 0 (identity(x)), partition x == 777.
            let mut writer_a = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                spec_zero.as_ref().clone(),
            )
            .build_v2_data();
            writer_a
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                .partition(Struct::from_iter([Some(Literal::long(777))]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let manifest_a = writer_a.write_manifest_file().await.unwrap();

            // Manifest B: 2.parquet under spec 1 (identity(y)), partition y == 888.
            let mut writer_b = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                spec_one.as_ref().clone(),
            )
            .build_v2_data();
            writer_b
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(1)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/2.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                .partition(Struct::from_iter([Some(Literal::long(888))]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let manifest_b = writer_b.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![manifest_a, manifest_b].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Writes a single live data file (1.parquet) under the NON-default
        /// `identity(x)` spec (id 0, partition `x == 1`), matching the parquet `x`
        /// column (`[1; 1024]`). Companion to [`Self::new_with_evolved_default_spec`].
        pub async fn setup_manifest_files_under_spec_zero(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            // Write the manifest under spec 0 (identity(x)), NOT the default spec 1.
            let spec_zero = self
                .table
                .metadata()
                .partition_spec_by_id(0)
                .expect("spec 0 must exist")
                .clone();

            let parquet_file_size = self.write_parquet_data_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                spec_zero.as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // identity(x) == 1, matching the parquet `x` column.
                                .partition(Struct::from_iter([Some(Literal::long(1))]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Writes one live data file under `identity(x)` whose manifest partition value
        /// (`x == 999`) differs from the parquet `x` column (`[1; 1024]`).
        ///
        /// The metadata value is authoritative for an identity-partition column, so the scan must
        /// return 999. A reader that read `x` from the file would return 1.
        pub async fn setup_manifest_files_partition_value_differs(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            let parquet_file_size = self.write_parquet_data_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // Partition value 999 != the parquet `x` column ([1; 1024]).
                                .partition(Struct::from_iter([Some(Literal::long(999))]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Writes one live data file under `identity(x)` whose manifest partition value is NULL.
        ///
        /// Column-projection rule 4 keeps a null partition value out of the constants map, so
        /// `x` resolves to null rather than erroring.
        pub async fn setup_manifest_files_null_partition(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            let parquet_file_size = self.write_parquet_data_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // NULL partition value for the identity(x) column.
                                .partition(Struct::from_iter([None]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        pub fn next_manifest_file(&self) -> OutputFile {
            self.table
                .file_io()
                .new_output(format!(
                    "{}/metadata/manifest_{}.avro",
                    self.table_location,
                    Uuid::new_v4()
                ))
                .unwrap()
        }

        pub async fn setup_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let parent_snapshot = current_snapshot
                .parent_snapshot(self.table.metadata())
                .unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            // Write the data files first, then use the file size in the manifest entries
            let parquet_file_size = self.write_parquet_data_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // The reader materializes an identity-partition column from this
                                // metadata value. The parquet `x` column is `[1; 1024]`, so the
                                // partition value must be 1 to keep the fixture consistent.
                                .partition(Struct::from_iter([Some(Literal::long(1))]))
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            writer
                .add_delete_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Deleted)
                        .snapshot_id(parent_snapshot.snapshot_id())
                        .sequence_number(parent_snapshot.sequence_number())
                        .file_sequence_number(parent_snapshot.sequence_number())
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/2.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // Consistent with the parquet `x` column (`[1; 1024]`); see the
                                // note on 1.parquet above.
                                .partition(Struct::from_iter([Some(Literal::long(1))]))
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            writer
                .add_existing_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Existing)
                        .snapshot_id(parent_snapshot.snapshot_id())
                        .sequence_number(parent_snapshot.sequence_number())
                        .file_sequence_number(parent_snapshot.sequence_number())
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/3.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                // Consistent with the parquet `x` column (`[1; 1024]`); see the
                                // note on 1.parquet above.
                                .partition(Struct::from_iter([Some(Literal::long(1))]))
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            // Write to manifest list
            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// A planning fixture for `plan_tasks`. It writes one parquet payload, then declares four
        /// data file entries pointing at it with hand-set sizes and offsets.
        ///
        /// The planning path never reads the file bytes, so the declared sizes make the split and
        /// pack behaviour deterministic. All four sit in partition `x == 1`.
        ///
        /// | Entry | Size | Offsets | Exercises |
        /// |---|---|---|---|
        /// | `big` | 1000 | `[0, 400, 800]` | the offsets-aware split |
        /// | `mid` | 600 | none | the fixed-size split |
        /// | `small_a`, `small_b` | 100 each | none | packing together |
        pub async fn setup_manifest_for_planning(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            // Write the single real parquet payload all four entries point at.
            self.write_parquet_data_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();

            let entry = |size: u64, offsets: Option<Vec<i64>>| {
                let mut builder = DataFileBuilder::default();
                builder
                    .partition_spec_id(0)
                    .content(DataContentType::Data)
                    .file_path(format!("{}/1.parquet", &self.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(size)
                    .record_count(1)
                    .partition(Struct::from_iter([Some(Literal::long(1))]))
                    .key_metadata(None);
                if offsets.is_some() {
                    builder.split_offsets(offsets);
                }
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(builder.build().unwrap())
                    .build()
            };

            writer
                .add_entry(entry(1000, Some(vec![0, 400, 800])))
                .unwrap();
            writer.add_entry(entry(600, None)).unwrap();
            writer.add_entry(entry(100, None)).unwrap();
            writer.add_entry(entry(100, None)).unwrap();

            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Re-write the current snapshot's manifest list as a V3 list carrying an assigned row-id
        /// range. The only way to make a planned task carry a non-`None` `first_row_id`.
        pub async fn rewrite_manifest_list_as_v3_with_row_range(&mut self, first_row_id: u64) {
            // The manifest LIST is parsed against the table's format version, so a V3-shaped list
            // read by a V2 table silently drops `first_row_id`. Upgrade the table first.
            let metadata = self.table.metadata().clone();
            let upgraded = metadata
                .into_builder(Some(
                    self.table
                        .metadata_location()
                        .unwrap_or_default()
                        .to_string(),
                ))
                .upgrade_format_version(repark_iceberg_format::spec::FormatVersion::V3)
                .unwrap()
                .build()
                .unwrap()
                .metadata;
            self.table = Table::builder()
                .metadata(upgraded)
                .identifier(self.table.identifier().clone())
                .file_io(self.table.file_io().clone())
                .metadata_location(
                    self.table
                        .metadata_location()
                        .unwrap_or_default()
                        .to_string(),
                )
                .build()
                .unwrap();

            let snapshot = self.table.metadata().current_snapshot().unwrap().clone();
            let manifest_list = snapshot
                .load_manifest_list(self.table.file_io(), self.table.metadata())
                .await
                .unwrap();
            let mut writer = ManifestListWriter::v3(
                self.table
                    .file_io()
                    .new_output(snapshot.manifest_list())
                    .unwrap(),
                snapshot.snapshot_id(),
                snapshot.parent_snapshot_id(),
                snapshot.sequence_number(),
                Some(first_row_id),
            );
            writer
                .add_manifests(manifest_list.entries().iter().cloned())
                .unwrap();
            writer.close().await.unwrap();
        }

        /// Writes identical Parquet data files (1.parquet, 2.parquet, 3.parquet)
        /// and returns the file size in bytes.
        fn write_parquet_data_files(&self) -> u64 {
            std::fs::create_dir_all(&self.table_location).unwrap();

            let schema = {
                let fields = vec![
                    arrow_schema::Field::new("x", arrow_schema::DataType::Int64, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "1".to_string(),
                        )])),
                    arrow_schema::Field::new("y", arrow_schema::DataType::Int64, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "2".to_string(),
                        )])),
                    arrow_schema::Field::new("z", arrow_schema::DataType::Int64, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "3".to_string(),
                        )])),
                    arrow_schema::Field::new("a", arrow_schema::DataType::Utf8, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "4".to_string(),
                        )])),
                    arrow_schema::Field::new("dbl", arrow_schema::DataType::Float64, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "5".to_string(),
                        )])),
                    arrow_schema::Field::new("i32", arrow_schema::DataType::Int32, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "6".to_string(),
                        )])),
                    arrow_schema::Field::new("i64", arrow_schema::DataType::Int64, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "7".to_string(),
                        )])),
                    arrow_schema::Field::new("bool", arrow_schema::DataType::Boolean, false)
                        .with_metadata(HashMap::from([(
                            PARQUET_FIELD_ID_META_KEY.to_string(),
                            "8".to_string(),
                        )])),
                ];
                Arc::new(arrow_schema::Schema::new(fields))
            };
            // x: [1, 1, 1, 1, ...]
            let col1 = Arc::new(Int64Array::from_iter_values(vec![1; 1024])) as ArrayRef;

            let mut values = vec![2; 512];
            values.append(vec![3; 200].as_mut());
            values.append(vec![4; 300].as_mut());
            values.append(vec![5; 12].as_mut());

            // y: [2, 2, 2, 2, ..., 3, 3, 3, 3, ..., 4, 4, 4, 4, ..., 5, 5, 5, 5]
            let col2 = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;

            let mut values = vec![3; 512];
            values.append(vec![4; 512].as_mut());

            // z: [3, 3, 3, 3, ..., 4, 4, 4, 4]
            let col3 = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;

            // a: ["Apache", "Apache", "Apache", ..., "Iceberg", "Iceberg", "Iceberg"]
            let mut values = vec!["Apache"; 512];
            values.append(vec!["Iceberg"; 512].as_mut());
            let col4 = Arc::new(StringArray::from_iter_values(values)) as ArrayRef;

            // dbl:
            let mut values = vec![100.0f64; 512];
            values.append(vec![150.0f64; 12].as_mut());
            values.append(vec![200.0f64; 500].as_mut());
            let col5 = Arc::new(Float64Array::from_iter_values(values)) as ArrayRef;

            // i32:
            let mut values = vec![100i32; 512];
            values.append(vec![150i32; 12].as_mut());
            values.append(vec![200i32; 500].as_mut());
            let col6 = Arc::new(Int32Array::from_iter_values(values)) as ArrayRef;

            // i64:
            let mut values = vec![100i64; 512];
            values.append(vec![150i64; 12].as_mut());
            values.append(vec![200i64; 500].as_mut());
            let col7 = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;

            // bool:
            let mut values = vec![false; 512];
            values.append(vec![true; 512].as_mut());
            let values: BooleanArray = values.into();
            let col8 = Arc::new(values) as ArrayRef;

            let to_write = RecordBatch::try_new(schema.clone(), vec![
                col1, col2, col3, col4, col5, col6, col7, col8,
            ])
            .unwrap();

            // Write the Parquet files
            let props = WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build();

            for n in 1..=3 {
                let file = File::create(format!("{}/{}.parquet", &self.table_location, n)).unwrap();
                let mut writer =
                    ArrowWriter::try_new(file, to_write.schema(), Some(props.clone())).unwrap();

                writer.write(&to_write).expect("Writing batch");

                // writer must be closed to write footer
                writer.close().unwrap();
            }

            std::fs::metadata(format!("{}/1.parquet", &self.table_location))
                .unwrap()
                .len()
        }

        pub async fn setup_unpartitioned_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let parent_snapshot = current_snapshot
                .parent_snapshot(self.table.metadata())
                .unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = Arc::new(PartitionSpec::unpartition_spec());

            // Write the data files first, then use the file size in the manifest entries
            let parquet_file_size = self.write_parquet_data_files();

            // Write data files using an empty partition for unpartitioned tables.
            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();

            // Create an empty partition value.
            let empty_partition = Struct::empty();

            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                .partition(empty_partition.clone())
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();

            writer
                .add_delete_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Deleted)
                        .snapshot_id(parent_snapshot.snapshot_id())
                        .sequence_number(parent_snapshot.sequence_number())
                        .file_sequence_number(parent_snapshot.sequence_number())
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/2.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                .partition(empty_partition.clone())
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();

            writer
                .add_existing_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Existing)
                        .snapshot_id(parent_snapshot.snapshot_id())
                        .sequence_number(parent_snapshot.sequence_number())
                        .file_sequence_number(parent_snapshot.sequence_number())
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/3.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(1)
                                .partition(empty_partition.clone())
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();

            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            // Write to manifest list
            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Writes the two data files for the NaN pins (see [`Self::new_nan_floats`]) and returns
        /// their byte sizes.
        ///
        /// `1.parquet` holds a NaN, finite and NULL truth table per float width. `2.parquet`
        /// holds only `x`, the file written before the float columns existed.
        fn write_nan_parquet_files(&self) -> (u64, u64) {
            std::fs::create_dir_all(&self.table_location).unwrap();

            let props = WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build();

            let field_id_metadata =
                |id: &str| HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);

            // 1.parquet: x + both float columns.
            let schema_with_floats = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("x", arrow_schema::DataType::Int64, false)
                    .with_metadata(field_id_metadata("1")),
                arrow_schema::Field::new("dbl_nan", arrow_schema::DataType::Float64, true)
                    .with_metadata(field_id_metadata("9")),
                arrow_schema::Field::new("flt_nan", arrow_schema::DataType::Float32, true)
                    .with_metadata(field_id_metadata("10")),
            ]));
            let x_col = Arc::new(Int64Array::from_iter_values([1, 2, 3, 4])) as ArrayRef;
            let dbl_col = Arc::new(Float64Array::from(vec![
                Some(f64::NAN),
                Some(100.5),
                None,
                Some(-7.25),
            ])) as ArrayRef;
            let flt_col = Arc::new(arrow_array::Float32Array::from(vec![
                Some(f32::NAN),
                Some(3.5),
                None,
                Some(8.75),
            ])) as ArrayRef;
            let with_floats =
                RecordBatch::try_new(schema_with_floats.clone(), vec![x_col, dbl_col, flt_col])
                    .unwrap();
            let file = File::create(format!("{}/1.parquet", &self.table_location)).unwrap();
            let mut writer =
                ArrowWriter::try_new(file, schema_with_floats, Some(props.clone())).unwrap();
            writer.write(&with_floats).expect("Writing batch");
            writer.close().unwrap();

            // 2.parquet: only x — written "before" ids 9/10 were added to the schema.
            let schema_x_only = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("x", arrow_schema::DataType::Int64, false)
                    .with_metadata(field_id_metadata("1")),
            ]));
            let x_col = Arc::new(Int64Array::from_iter_values([100, 200])) as ArrayRef;
            let x_only = RecordBatch::try_new(schema_x_only.clone(), vec![x_col]).unwrap();
            let file = File::create(format!("{}/2.parquet", &self.table_location)).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema_x_only, Some(props)).unwrap();
            writer.write(&x_only).expect("Writing batch");
            writer.close().unwrap();

            let size_of = |name: &str| {
                std::fs::metadata(format!("{}/{}", &self.table_location, name))
                    .unwrap()
                    .len()
            };
            (size_of("1.parquet"), size_of("2.parquet"))
        }

        /// Declares `1.parquet` + `2.parquet` from [`Self::write_nan_parquet_files`] as the two
        /// live data files of the current snapshot (unpartitioned V2 manifest).
        pub async fn setup_nan_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = Arc::new(PartitionSpec::unpartition_spec());

            let (size_1, size_2) = self.write_nan_parquet_files();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();

            for (file_name, size, record_count) in
                [("1.parquet", size_1, 4u64), ("2.parquet", size_2, 2u64)]
            {
                writer
                    .add_entry(
                        ManifestEntry::builder()
                            .status(ManifestStatus::Added)
                            .data_file(
                                DataFileBuilder::default()
                                    .partition_spec_id(0)
                                    .content(DataContentType::Data)
                                    .file_path(format!("{}/{}", &self.table_location, file_name))
                                    .file_format(DataFileFormat::Parquet)
                                    .file_size_in_bytes(size)
                                    .record_count(record_count)
                                    .partition(Struct::empty())
                                    .key_metadata(None)
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .unwrap();
            }

            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Writes `1.parquet` with no field-id metadata, the `add_files` migration shape, and
        /// with the physical column order reversed against the table schema.
        ///
        /// A position-based fallback would read `y`'s values into `x`. Only the name mapping
        /// recovers the correct columns. Returns the file size for the manifest entry.
        fn write_id_less_reversed_parquet(&self) -> u64 {
            std::fs::create_dir_all(&self.table_location).unwrap();

            // NB: deliberately NO PARQUET_FIELD_ID_META_KEY on any field, so the reader takes its
            // "missing field ids" branch (name mapping when present, positional fallback otherwise).
            let schema = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("y", arrow_schema::DataType::Int64, false),
                arrow_schema::Field::new("x", arrow_schema::DataType::Int64, false),
            ]));

            let y = Arc::new(Int64Array::from_iter_values(vec![20, 30, 40, 50])) as ArrayRef;
            let x = Arc::new(Int64Array::from_iter_values(vec![1, 1, 1, 1])) as ArrayRef;
            let to_write = RecordBatch::try_new(schema.clone(), vec![y, x]).unwrap();

            let props = WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build();
            let file = File::create(format!("{}/1.parquet", &self.table_location)).unwrap();
            let mut writer = ArrowWriter::try_new(file, to_write.schema(), Some(props)).unwrap();
            writer.write(&to_write).expect("Writing batch");
            writer.close().unwrap();

            std::fs::metadata(format!("{}/1.parquet", &self.table_location))
                .unwrap()
                .len()
        }

        /// Sets up a single-entry unpartitioned manifest over the ID-less reversed
        /// `1.parquet` written by [`Self::write_id_less_reversed_parquet`]. The end-to-end
        /// name-mapping read pin plans this and asserts the columns land correctly.
        pub async fn setup_name_mapping_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = Arc::new(PartitionSpec::unpartition_spec());

            let parquet_file_size = self.write_id_less_reversed_parquet();

            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();

            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(parquet_file_size)
                                .record_count(4)
                                .partition(Struct::empty())
                                .key_metadata(None)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();

            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        pub async fn setup_deadlock_manifests(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let _parent_snapshot = current_snapshot
                .parent_snapshot(self.table.metadata())
                .unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            // 1. Write DATA manifest with MULTIPLE entries to fill buffer
            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();

            // Add 10 data entries
            for i in 0..10 {
                writer
                    .add_entry(
                        ManifestEntry::builder()
                            .status(ManifestStatus::Added)
                            .data_file(
                                DataFileBuilder::default()
                                    .partition_spec_id(0)
                                    .content(DataContentType::Data)
                                    .file_path(format!("{}/{}.parquet", &self.table_location, i))
                                    .file_format(DataFileFormat::Parquet)
                                    .file_size_in_bytes(100)
                                    .record_count(1)
                                    .partition(Struct::from_iter([Some(Literal::long(100))]))
                                    .key_metadata(None)
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .unwrap();
            }
            let data_manifest = writer.write_manifest_file().await.unwrap();

            // 2. Write DELETE manifest
            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                None,
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_deletes();

            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::PositionDeletes)
                                .file_path(format!("{}/del.parquet", &self.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(100)
                                .record_count(1)
                                .partition(Struct::from_iter([Some(Literal::long(100))]))
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
            let delete_manifest = writer.write_manifest_file().await.unwrap();

            // Write to manifest list - DATA FIRST then DELETE
            // This order is crucial for reproduction
            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_manifest, delete_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        /// Writes two data manifests in distinct `identity(x)` partitions, each with a distinct
        /// file size. A scan filtered to `x == 1` prunes the other manifest, which is the
        /// `skipped_data_manifests` path.
        ///
        /// Returns both sizes, so a test can assert `total_file_size_in_bytes` exactly.
        pub async fn setup_two_data_manifests_distinct_partitions(&mut self) -> (u64, u64) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            let size_partition_one = 111u64;
            let size_partition_two = 222u64;

            let write_single_file_manifest =
                |partition_value: i64, file_name: &'static str, file_size: u64| {
                    let writer = ManifestWriterBuilder::new(
                        self.next_manifest_file(),
                        Some(current_snapshot.snapshot_id()),
                        None,
                        current_schema.clone(),
                        current_partition_spec.as_ref().clone(),
                    )
                    .build_v2_data();
                    let path = format!("{}/{}", &self.table_location, file_name);
                    (writer, partition_value, path, file_size)
                };

            let mut manifests = vec![];
            for (mut writer, partition_value, path, file_size) in [
                write_single_file_manifest(1, "p1.parquet", size_partition_one),
                write_single_file_manifest(2, "p2.parquet", size_partition_two),
            ] {
                writer
                    .add_entry(
                        ManifestEntry::builder()
                            .status(ManifestStatus::Added)
                            .data_file(
                                DataFileBuilder::default()
                                    .partition_spec_id(0)
                                    .content(DataContentType::Data)
                                    .file_path(path)
                                    .file_format(DataFileFormat::Parquet)
                                    .file_size_in_bytes(file_size)
                                    .record_count(1)
                                    .partition(Struct::from_iter([Some(Literal::long(
                                        partition_value,
                                    ))]))
                                    .key_metadata(None)
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .unwrap();
                manifests.push(writer.write_manifest_file().await.unwrap());
            }

            let mut manifest_list_write = ManifestListWriter::v2(
                self.table
                    .file_io()
                    .new_output(current_snapshot.manifest_list())
                    .unwrap(),
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(manifests.into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();

            (size_partition_one, size_partition_two)
        }
    }

    #[test]
    fn test_table_scan_columns() {
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().select(["x", "y"]).build().unwrap();
        assert_eq!(
            Some(vec!["x".to_string(), "y".to_string()]),
            table_scan.column_names
        );

        let table_scan = table
            .scan()
            .select(["x", "y"])
            .select(["z"])
            .build()
            .unwrap();
        assert_eq!(Some(vec!["z".to_string()]), table_scan.column_names);
    }

    #[test]
    fn test_select_all() {
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().select_all().build().unwrap();
        assert!(table_scan.column_names.is_none());
    }

    #[test]
    fn test_select_no_exist_column() {
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().select(["x", "y", "z", "a", "b"]).build();
        assert!(table_scan.is_err());
    }

    #[test]
    fn test_table_scan_default_snapshot_id() {
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().build().unwrap();
        assert_eq!(
            table.metadata().current_snapshot().unwrap().snapshot_id(),
            table_scan.snapshot().unwrap().snapshot_id()
        );
    }

    #[test]
    fn test_table_scan_non_exist_snapshot_id() {
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().snapshot_id(1024).build();
        assert!(table_scan.is_err());
    }

    #[test]
    fn test_table_scan_with_snapshot_id() {
        let table = TableTestFixture::new().table;

        let table_scan = table
            .scan()
            .snapshot_id(3051729675574597004)
            .with_row_selection_enabled(true)
            .build()
            .unwrap();
        assert_eq!(
            table_scan.snapshot().unwrap().snapshot_id(),
            3051729675574597004
        );
    }

    // The shared metadata fixture carries two snapshots and a `test` tag on the older one, so
    // `use_ref` can be proved against a non-current snapshot.
    /// Current snapshot id (also what the auto-injected `main` ref points at).
    const CURRENT_SNAPSHOT_ID: i64 = 3055729675574597004;
    /// Older snapshot id the `test` tag references.
    const TAG_TEST_SNAPSHOT_ID: i64 = 3051729675574597004;

    #[test]
    fn test_table_scan_use_ref_main_resolves_to_current_snapshot() {
        // RISK: `use_ref("main")` must resolve to the table default (current
        // snapshot), matching Java `useRef(MAIN_BRANCH)` — same as a plain build.
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().use_ref("main").build().unwrap();
        assert_eq!(
            table_scan.snapshot().unwrap().snapshot_id(),
            CURRENT_SNAPSHOT_ID
        );
        assert_eq!(
            table_scan.snapshot().unwrap().snapshot_id(),
            table.metadata().current_snapshot().unwrap().snapshot_id()
        );
    }

    #[test]
    fn test_table_scan_use_ref_tag_resolves_to_referenced_snapshot() {
        // RISK (CORE): a ref pointing at a DIFFERENT snapshot must scan THAT
        // snapshot, not the current one. The `test` tag points at the older
        // snapshot; resolving it must NOT fall back to the current snapshot.
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().use_ref("test").build().unwrap();
        assert_eq!(
            table_scan.snapshot().unwrap().snapshot_id(),
            TAG_TEST_SNAPSHOT_ID
        );
        assert_ne!(
            table_scan.snapshot().unwrap().snapshot_id(),
            table.metadata().current_snapshot().unwrap().snapshot_id()
        );
    }

    #[test]
    fn test_table_scan_use_ref_unknown_ref_errors() {
        // RISK: an unknown ref name must error (Java "Cannot find ref %s"), NOT
        // silently fall back to the current snapshot. The name appears in the
        // message.
        let table = TableTestFixture::new().table;

        let result = table.scan().use_ref("does_not_exist").build();
        let error = result.expect_err("unknown ref should error");
        assert_eq!(error.kind(), repark_iceberg_error::ErrorKind::DataInvalid);
        assert!(
            error.message().contains("does_not_exist"),
            "error should name the missing ref, got: {error}"
        );
    }

    #[test]
    fn test_table_scan_use_ref_and_snapshot_id_both_set_errors() {
        // RISK: a ref AND an explicit snapshot id are contradictory selectors
        // (Java "Cannot override ref, already set snapshot id") — reject, do not
        // silently let one win.
        let table = TableTestFixture::new().table;

        let result = table
            .scan()
            .use_ref("test")
            .snapshot_id(CURRENT_SNAPSHOT_ID)
            .build();
        let error = result.expect_err("ref + snapshot id should error");
        assert_eq!(error.kind(), repark_iceberg_error::ErrorKind::DataInvalid);

        // Order-independent: setting the snapshot id first must reject too.
        let result = table
            .scan()
            .snapshot_id(CURRENT_SNAPSHOT_ID)
            .use_ref("test")
            .build();
        assert!(result.is_err());
    }

    #[test]
    fn test_table_scan_default_without_use_ref_unchanged() {
        // RISK: not calling `use_ref` must leave the default (current snapshot)
        // resolution completely unchanged.
        let table = TableTestFixture::new().table;

        let table_scan = table.scan().build().unwrap();
        assert_eq!(
            table_scan.snapshot().unwrap().snapshot_id(),
            table.metadata().current_snapshot().unwrap().snapshot_id()
        );
    }

    #[tokio::test]
    async fn test_plan_files_use_ref_main_equivalent_to_default_scan() {
        // RISK: `use_ref("main")` must plan the SAME file set as a plain default
        // scan (the current snapshot) — proving the resolved snapshot flows
        // through the full planning pipeline identically.
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        async fn collect_sorted_paths(scan: super::TableScan) -> Vec<String> {
            let tasks: Vec<FileScanTask> = scan
                .plan_files()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let mut paths: Vec<String> = tasks
                .into_iter()
                .map(|task| task.data_file_path.to_string())
                .collect();
            paths.sort();
            paths
        }

        let default_paths = collect_sorted_paths(fixture.table.scan().build().unwrap()).await;
        let use_ref_paths =
            collect_sorted_paths(fixture.table.scan().use_ref("main").build().unwrap()).await;

        assert_eq!(default_paths, use_ref_paths);
        assert_eq!(use_ref_paths.len(), 2);
    }

    #[tokio::test]
    async fn test_plan_files_use_non_main_ref_plans_referenced_snapshot() {
        // A non-main ref's snapshot must flow through the full planning pipeline, not only
        // snapshot-id resolution. A tag at the current snapshot must plan the same files as the
        // default scan.
        //
        // The fixture's `test` tag points at the older snapshot, whose manifest list is never
        // written, so this test adds its own tag at the current snapshot.
        let mut fixture = TableTestFixture::new();

        // Add a non-main tag pointing at the current snapshot, then rebuild the
        // table so the fixture's planning setup runs against the augmented refs.
        let current_snapshot_id = fixture
            .table
            .metadata()
            .current_snapshot()
            .unwrap()
            .snapshot_id();
        let metadata_with_tag = fixture
            .table
            .metadata()
            .clone()
            .into_builder(Some("metadata/v1.json".to_string()))
            .set_ref("at_current", SnapshotReference {
                snapshot_id: current_snapshot_id,
                retention: SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            })
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        fixture.table = Table::builder()
            .metadata(metadata_with_tag)
            .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
            .file_io(fixture.table.file_io().clone())
            .metadata_location(format!("{}/metadata/v1.json", &fixture.table_location))
            .build()
            .unwrap();

        fixture.setup_manifest_files().await;

        async fn collect_sorted_paths(scan: super::TableScan) -> Vec<String> {
            let tasks: Vec<FileScanTask> = scan
                .plan_files()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let mut paths: Vec<String> = tasks
                .into_iter()
                .map(|task| task.data_file_path.to_string())
                .collect();
            paths.sort();
            paths
        }

        let default_paths = collect_sorted_paths(fixture.table.scan().build().unwrap()).await;
        let use_ref_paths =
            collect_sorted_paths(fixture.table.scan().use_ref("at_current").build().unwrap()).await;

        assert_eq!(default_paths, use_ref_paths);
        assert_eq!(use_ref_paths.len(), 2);
    }

    #[tokio::test]
    async fn test_plan_files_on_table_without_any_snapshots() {
        let table = TableTestFixture::new_empty().table;
        let batch_stream = table.scan().build().unwrap().to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();
        assert!(batches.is_empty());
    }

    /// The manifest -> task wiring pin. `into_file_scan_task` is the single seam carrying row
    /// lineage onto the `FileScanTask`, and `None`-ing both fields there passed the entire suite.
    #[tokio::test]
    async fn test_plan_files_threads_row_lineage_onto_the_task() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        fixture
            .rewrite_manifest_list_as_v3_with_row_range(1_000)
            .await;

        let table_scan = fixture.table.scan().build().unwrap();
        let mut tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        tasks.sort_by_key(|task| task.data_file_path.to_string());
        assert_eq!(tasks.len(), 2, "fixture precondition");

        // The manifest range starts at 1000 and each entry advances it by its record count, so the
        // two tasks take DIFFERENT ids.
        let first_row_ids: Vec<Option<i64>> = tasks.iter().map(|t| t.first_row_id).collect();
        assert!(
            first_row_ids.iter().all(Option::is_some),
            "every planned task must carry the row-id range its manifest assigned, got \
             {first_row_ids:?}"
        );
        assert_ne!(
            first_row_ids[0], first_row_ids[1],
            "the two files must NOT share a row-id range"
        );
        assert!(
            first_row_ids.iter().flatten().all(|id| *id >= 1_000),
            "ids start at the manifest's assigned range, not at 0, got {first_row_ids:?}"
        );

        assert!(
            tasks.iter().all(|task| task.file_sequence_number.is_some()),
            "the file sequence number is threaded from the manifest entry too"
        );
    }

    #[tokio::test]
    async fn test_plan_files_no_deletions() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Create table scan for current snapshot and plan files
        let table_scan = fixture
            .table
            .scan()
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let mut tasks = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_fold(vec![], |mut acc, task| async move {
                acc.push(task);
                Ok(acc)
            })
            .await
            .unwrap();

        assert_eq!(tasks.len(), 2);

        tasks.sort_by_key(|t| t.data_file_path.to_string());

        // Check first task is added data file
        assert_eq!(
            tasks[0].data_file_path.as_ref(),
            format!("{}/1.parquet", &fixture.table_location)
        );

        // Check second task is existing data file
        assert_eq!(
            tasks[1].data_file_path.as_ref(),
            format!("{}/3.parquet", &fixture.table_location)
        );
    }

    // plan_tasks() — split + bin-pack grouping (Java Scan.planTasks()).

    /// The total byte length across all sub-tasks of all groups — the conservation quantity that
    /// must equal the sum of the source files' declared sizes (the split tiles every file with no
    /// gap/overlap).
    fn total_group_length(groups: &[CombinedScanTask]) -> u64 {
        groups
            .iter()
            .flat_map(|group| group.tasks().iter())
            .map(|task| task.length)
            .sum()
    }

    /// End-to-end: the planning fixture (files 1000+600+100+100 = 1800 declared bytes; the 1000-byte
    /// file carries split offsets [0,400,800]) plans into groups whose per-group weight is within
    /// the target and whose total length is conserved.
    #[tokio::test]
    async fn test_plan_tasks_groups_conserve_length_and_respect_target() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        // target=500, lookback large, open-file-cost=0 so the weight is purely the byte length
        // (isolates the split + pack from the open-cost floor).
        let table_scan = fixture
            .table
            .scan()
            .with_split_size(500)
            .with_split_lookback(10)
            .with_split_open_file_cost(0)
            .build()
            .unwrap();

        let groups: Vec<CombinedScanTask> = table_scan
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // Length conservation: every byte of every file is covered exactly once.
        assert_eq!(
            total_group_length(&groups),
            1800,
            "the split must tile all four files (1000+600+100+100) exactly"
        );

        // With open-file-cost 0 the weight == group length, so every group must be <= target
        // UNLESS it is a single oversized sub-task (none here: max sub-task is the 600-byte file's
        // 500-byte first window, still <= 500... actually fixed-size keeps each <= target).
        for group in &groups {
            let weight: u64 = group.tasks().iter().map(|t| t.length).sum();
            assert!(
                weight <= 500 || group.files_count() == 1,
                "group weight {weight} exceeds target 500 and is not a lone oversized task"
            );
            // size_bytes is the sum of member lengths (not the weight).
            assert_eq!(group.size_bytes(), weight);
        }

        // The 1000-byte file is offsets-aware split into windows (0,400)(400,400)(800,200); the
        // 600-byte file is fixed-size split into (0,500)(500,100); the two 100-byte files are whole.
        // ⇒ 3 + 2 + 1 + 1 = 7 sub-tasks total across all groups.
        let total_sub_tasks: usize = groups.iter().map(|g| g.files_count()).sum();
        assert_eq!(total_sub_tasks, 7, "expected 7 split sub-tasks");
    }

    /// A LARGE target collapses everything into a single group (one bin holds all 1800 bytes).
    #[tokio::test]
    async fn test_plan_tasks_large_target_single_group() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let table_scan = fixture
            .table
            .scan()
            .with_split_size(1_000_000)
            .with_split_open_file_cost(0)
            .build()
            .unwrap();

        let groups: Vec<CombinedScanTask> = table_scan
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // The 1000-byte file's offsets still split it into 3 windows (offsets-aware IGNORES target),
        // but they all pack into ONE bin with everything else.
        assert_eq!(
            groups.len(),
            1,
            "a huge target packs all sub-tasks into one group"
        );
        assert_eq!(total_group_length(&groups), 1800);
    }

    /// The open-file-cost floor inflates each task's weight, forcing MORE groups than the raw byte
    /// length would. Mutation bait: if the weight ignored the `(1 + #deletes) * openFileCost` floor,
    /// the group count would collapse to the length-only case.
    #[tokio::test]
    async fn test_plan_tasks_open_file_cost_floor_changes_grouping() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        // target = 500, open-file-cost = 500. Each whole/sub-task now weighs at least 500 (the
        // floor for a delete-free task is 1 * 500), so NO two sub-tasks can share a bin — every
        // sub-task lands in its own group.
        let table_scan = fixture
            .table
            .scan()
            .with_split_size(500)
            .with_split_lookback(10)
            .with_split_open_file_cost(500)
            .build()
            .unwrap();

        let groups: Vec<CombinedScanTask> = table_scan
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // 7 sub-tasks, each its own group because the floor (>=500) fills the 500 target alone.
        assert_eq!(
            groups.len(),
            7,
            "the open-file-cost floor must force one group per sub-task (mutation bait)"
        );
        assert_eq!(total_group_length(&groups), 1800);
    }

    /// `plan_tasks` rejects an invalid split target (Java `validatePlanningArguments`).
    #[tokio::test]
    async fn test_plan_tasks_rejects_zero_lookback() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let table_scan = fixture
            .table
            .scan()
            .with_split_size(500)
            .with_split_lookback(0)
            .build()
            .unwrap();

        assert!(
            table_scan.plan_tasks().await.is_err(),
            "lookback 0 must be rejected"
        );
    }

    /// `plan_tasks` over a snapshotless table is an empty stream (no panic).
    #[tokio::test]
    async fn test_plan_tasks_empty_when_no_snapshot() {
        let fixture = TableTestFixture::new_empty();
        let table_scan = fixture.table.scan().build().unwrap();
        let groups: Vec<CombinedScanTask> = table_scan
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(groups.is_empty());
    }

    /// The builder knobs resolve from table properties when no scan-time override is given, and the
    /// override wins over the property (Java `BaseScan.targetSplitSize` precedence). Pinned by the
    /// resulting group count differing between the property default and an override.
    #[tokio::test]
    async fn test_plan_tasks_split_size_override_wins_over_property() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        // Override target to a tiny 200 bytes with no open-file-cost ⇒ many small groups.
        let scan_small = fixture
            .table
            .scan()
            .with_split_size(200)
            .with_split_open_file_cost(0)
            .build()
            .unwrap();
        let small: Vec<CombinedScanTask> = scan_small
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // A big override target ⇒ fewer (one) groups. The override must change the outcome.
        let scan_big = fixture
            .table
            .scan()
            .with_split_size(1_000_000)
            .with_split_open_file_cost(0)
            .build()
            .unwrap();
        let big: Vec<CombinedScanTask> = scan_big
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(
            small.len() > big.len(),
            "a smaller split target must yield more groups (override is load-bearing): {} vs {}",
            small.len(),
            big.len()
        );
        // Length is conserved regardless of target.
        assert_eq!(total_group_length(&small), 1800);
        assert_eq!(total_group_length(&big), 1800);
    }

    /// Drains a `FileScanTask` stream into a path-sorted `Vec`, asserting every item is
    /// `Ok`. Used by the metrics-emission tests so they consume the WHOLE stream (the
    /// trigger for a `ScanReport`).
    async fn drain_sorted(stream: FileScanTaskStream) -> Vec<FileScanTask> {
        let mut tasks: Vec<FileScanTask> = stream.try_collect().await.unwrap();
        tasks.sort_by_key(|task| task.data_file_path.to_string());
        tasks
    }

    /// Extracts the single `i64` counter value for a metric, panicking if the metric is
    /// absent — a sharp failure when an expected counter was left `None`.
    fn counter(value: Option<crate::metrics::CounterResult>, metric: &str) -> i64 {
        value
            .unwrap_or_else(|| panic!("metric {metric} should be present"))
            .value
    }

    /// Risk (TEST 1 / mutation d): installing the metrics machinery silently changes the
    /// planned task set even when NO reporter is configured. Pins the default (opt-in-OFF)
    /// scan plans EXACTLY the same tasks as before — the byte-unchanged guarantee.
    #[tokio::test]
    async fn test_plan_files_without_reporter_is_unchanged() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let table_scan = fixture.table.scan().build().unwrap();
        let tasks = drain_sorted(table_scan.plan_files().await.unwrap()).await;

        // Identical to `test_plan_files_no_deletions`: 1.parquet (Added) + 3.parquet
        // (Existing); the 2.parquet Deleted tombstone is filtered out.
        assert_eq!(tasks.len(), 2);
        assert_eq!(
            tasks[0].data_file_path.as_ref(),
            format!("{}/1.parquet", &fixture.table_location)
        );
        assert_eq!(
            tasks[1].data_file_path.as_ref(),
            format!("{}/3.parquet", &fixture.table_location)
        );
    }

    /// A default scan must thread `None` into the plan context, and `Some` only with a reporter.
    ///
    /// Mutation this catches: installing a collector unconditionally. Counting does not change
    /// which tasks are planned, so the task-set tests cannot see it.
    #[tokio::test]
    async fn test_no_reporter_means_no_collector_installed() {
        let fixture = TableTestFixture::new();

        let scan_without_reporter = fixture.table.scan().build().unwrap();
        assert!(
            scan_without_reporter.metrics.is_none(),
            "no reporter ⇒ no metrics context on the scan"
        );
        assert!(
            scan_without_reporter
                .plan_context
                .as_ref()
                .unwrap()
                .metrics_collector
                .is_none(),
            "no reporter ⇒ no collector threaded into planning (opt-in)"
        );

        let reporter = Arc::new(InMemoryMetricsReporter::new());
        let scan_with_reporter = fixture
            .table
            .scan()
            .with_metrics_reporter(reporter)
            .build()
            .unwrap();
        assert!(
            scan_with_reporter
                .plan_context
                .as_ref()
                .unwrap()
                .metrics_collector
                .is_some(),
            "a reporter ⇒ a collector is installed"
        );
    }

    /// Risk (TEST 2): the emitted report carries the wrong table / snapshot / filter /
    /// projection, or inaccurate counters (data-file count, manifest totals, summed bytes).
    /// Pins ONE report with the right identity AND every cleanly-collected counter exact.
    #[tokio::test]
    async fn test_scan_report_emitted_with_accurate_counters_on_full_consumption() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let parquet_file_size = std::fs::metadata(format!("{}/1.parquet", &fixture.table_location))
            .unwrap()
            .len() as i64;
        let snapshot_id = fixture
            .table
            .metadata()
            .current_snapshot()
            .unwrap()
            .snapshot_id();

        let reporter = Arc::new(InMemoryMetricsReporter::new());
        let table_scan = fixture
            .table
            .scan()
            .with_metrics_reporter(reporter.clone())
            .build()
            .unwrap();

        // No report until the stream is consumed.
        assert!(reporter.last_report().is_none(), "no report before consume");

        let tasks = drain_sorted(table_scan.plan_files().await.unwrap()).await;
        assert_eq!(tasks.len(), 2, "1.parquet + 3.parquet, tombstone dropped");

        let report = reporter
            .last_scan_report()
            .expect("a scan report after full consumption");

        // Report identity.
        assert_eq!(report.table_name, "db.table1");
        assert_eq!(report.snapshot_id, snapshot_id);
        // No scan filter ⇒ the report's filter is `alwaysTrue` (Java `BaseScan.filter()`).
        assert_eq!(report.filter, Predicate::AlwaysTrue);
        // The default projection is all 8 columns of the fixture schema.
        assert_eq!(report.projected_field_ids.len(), 8);
        assert!(report.projected_field_names.contains(&"x".to_string()));

        let metrics = &report.scan_metrics;
        // 1 data manifest, 0 delete manifests in the fixture's list.
        assert_eq!(
            counter(metrics.total_data_manifests.clone(), "total-data"),
            1
        );
        assert_eq!(
            counter(metrics.total_delete_manifests.clone(), "total-delete"),
            0
        );
        // No filter ⇒ the single data manifest is scanned, none skipped.
        assert_eq!(
            counter(metrics.scanned_data_manifests.clone(), "scanned"),
            1
        );
        assert_eq!(
            counter(metrics.skipped_data_manifests.clone(), "skipped"),
            0
        );
        // result-data-files == # tasks; no deletes attached.
        assert_eq!(counter(metrics.result_data_files.clone(), "result-data"), 2);
        assert_eq!(
            counter(metrics.result_delete_files.clone(), "result-delete"),
            0
        );
        // total bytes == sum of the two produced data files' sizes.
        assert_eq!(
            counter(metrics.total_file_size_in_bytes.clone(), "total-bytes"),
            2 * parquet_file_size
        );
        // The planning timer is populated (1 timed event).
        let timer = metrics
            .total_planning_duration
            .clone()
            .expect("planning duration present");
        assert_eq!(timer.count, 1);
    }

    /// A pruned manifest must count as skipped, and its file must not leak into the result.
    ///
    /// Mutation this catches: counting a pruned manifest as scanned, or summing its bytes.
    #[tokio::test]
    async fn test_filtered_scan_reports_pruned_manifest_as_skipped() {
        let mut fixture = TableTestFixture::new();
        let (size_partition_one, _size_partition_two) =
            fixture.setup_two_data_manifests_distinct_partitions().await;

        let reporter = Arc::new(InMemoryMetricsReporter::new());
        let table_scan = fixture
            .table
            .scan()
            .with_filter(Reference::new("x").equal_to(Datum::long(1)))
            .with_metrics_reporter(reporter.clone())
            .build()
            .unwrap();

        let tasks = drain_sorted(table_scan.plan_files().await.unwrap()).await;

        // Only the `x == 1` file survives; the `x == 2` file's manifest was pruned.
        assert_eq!(tasks.len(), 1);
        assert_eq!(
            tasks[0].data_file_path.as_ref(),
            format!("{}/p1.parquet", &fixture.table_location)
        );
        assert!(
            !tasks
                .iter()
                .any(|task| task.data_file_path.ends_with("p2.parquet")),
            "the pruned x==2 file must not appear in the result"
        );

        let report = reporter.last_scan_report().expect("a scan report");
        let metrics = &report.scan_metrics;

        assert_eq!(counter(metrics.total_data_manifests.clone(), "total"), 2);
        assert_eq!(
            counter(metrics.scanned_data_manifests.clone(), "scanned"),
            1
        );
        assert_eq!(
            counter(metrics.skipped_data_manifests.clone(), "skipped"),
            1,
            "the x==2 manifest is pruned"
        );
        // scanned + skipped == total.
        assert_eq!(
            counter(metrics.scanned_data_manifests.clone(), "s")
                + counter(metrics.skipped_data_manifests.clone(), "k"),
            counter(metrics.total_data_manifests.clone(), "t"),
        );
        assert_eq!(counter(metrics.result_data_files.clone(), "result"), 1);
        // Only the surviving file's bytes are summed (the pruned file's are not).
        assert_eq!(
            counter(metrics.total_file_size_in_bytes.clone(), "bytes"),
            size_partition_one as i64,
        );
    }

    /// Delete manifests and delete files must be counted separately from data files.
    ///
    /// Mutation this catches: folding delete files into `result_data_files`, or never counting
    /// the delete manifest.
    #[tokio::test]
    async fn test_delete_manifest_fixture_counts_delete_files_separately() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_deadlock_manifests().await;

        let reporter = Arc::new(InMemoryMetricsReporter::new());
        let table_scan = fixture
            .table
            .scan()
            .with_metrics_reporter(reporter.clone())
            .build()
            .unwrap();

        let tasks = drain_sorted(table_scan.plan_files().await.unwrap()).await;
        // 10 data files, each picking up the single position-delete in their shared
        // partition (x == 100).
        assert_eq!(tasks.len(), 10);
        let total_delete_refs: usize = tasks.iter().map(|task| task.deletes.len()).sum();

        let report = reporter.last_scan_report().expect("a scan report");
        let metrics = &report.scan_metrics;

        assert_eq!(counter(metrics.total_data_manifests.clone(), "data"), 1);
        assert_eq!(
            counter(metrics.total_delete_manifests.clone(), "delete-manifests"),
            1,
            "the one delete manifest is counted"
        );
        // result_data_files counts ONLY the 10 data tasks, not the delete file.
        assert_eq!(
            counter(metrics.result_data_files.clone(), "result-data"),
            10
        );
        // result_delete_files == total delete-file references across the tasks.
        assert_eq!(
            counter(metrics.result_delete_files.clone(), "result-delete"),
            total_delete_refs as i64,
        );
        assert!(
            total_delete_refs >= 1,
            "the delete file must attach to at least one data task"
        );
    }

    /// Fully consuming the stream must produce exactly one report. Re-polling the exhausted
    /// stream must not report again.
    ///
    /// Mutation this catches: reporting per task, or never reporting.
    #[tokio::test]
    async fn test_scan_report_emitted_exactly_once() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // A counting reporter that records HOW MANY times `report` was called.
        #[derive(Debug, Default)]
        struct CountingReporter {
            count: std::sync::atomic::AtomicUsize,
        }
        impl crate::metrics::MetricsReporter for CountingReporter {
            fn report(&self, _report: MetricsReport) {
                self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let reporter = Arc::new(CountingReporter::default());
        let table_scan = fixture
            .table
            .scan()
            .with_metrics_reporter(reporter.clone())
            .build()
            .unwrap();

        let mut stream = table_scan.plan_files().await.unwrap();
        // Drain task-by-task; the report must NOT fire per task.
        let mut seen = 0;
        while let Some(task) = stream.try_next().await.unwrap() {
            let _ = task;
            seen += 1;
            assert_eq!(
                reporter.count.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "no report should be emitted mid-stream (after {seen} tasks)"
            );
        }

        assert_eq!(seen, 2);
        assert_eq!(
            reporter.count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "exactly one report on full consumption"
        );

        // Re-polling the exhausted stream does not re-report.
        assert!(stream.try_next().await.unwrap().is_none());
        assert_eq!(
            reporter.count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "re-polling an exhausted stream does not re-report"
        );
    }

    /// A consumer that abandons the stream must get no report, and must not hang. Java reports
    /// only on close after full consumption, and this wrapper emits only at exhaustion.
    ///
    /// Mutation this catches: reporting partial counts on an early drop. It also pins that the
    /// spawned planning tasks do not deadlock when the receiver drops early.
    #[tokio::test]
    async fn test_partial_consume_then_drop_emits_no_report() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_deadlock_manifests().await;

        let reporter = Arc::new(InMemoryMetricsReporter::new());
        let table_scan = fixture
            .table
            .scan()
            .with_metrics_reporter(reporter.clone())
            .build()
            .unwrap();

        let mut stream = table_scan.plan_files().await.unwrap();
        // Pull only 3 of the fixture's 10 tasks, then abandon the stream.
        for _ in 0..3 {
            stream
                .try_next()
                .await
                .unwrap()
                .expect("a task should be produced");
        }
        drop(stream);

        // No `Ready(None)` was observed, so no report should have been emitted — a
        // partial-count report would be wrong. (Drop must not hang on the producers.)
        assert!(
            reporter.last_report().is_none(),
            "dropping the stream before exhaustion must NOT emit a (partial) report"
        );
    }

    /// Risk: the byte counters are reported with the wrong unit. Pins the bytes counter on
    /// an emitted report carries `MetricUnit::Bytes` (end-to-end, not just at the collector).
    #[tokio::test]
    async fn test_emitted_byte_counter_carries_bytes_unit() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let reporter = Arc::new(InMemoryMetricsReporter::new());
        let table_scan = fixture
            .table
            .scan()
            .with_metrics_reporter(reporter.clone())
            .build()
            .unwrap();

        let _ = drain_sorted(table_scan.plan_files().await.unwrap()).await;
        let report = reporter.last_scan_report().expect("a scan report");
        assert_eq!(
            report.scan_metrics.total_file_size_in_bytes.unwrap().unit,
            MetricUnit::Bytes
        );
    }

    #[tokio::test]
    async fn test_open_parquet_no_deletions() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Create table scan for current snapshot and plan files
        let table_scan = fixture
            .table
            .scan()
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        let col = batches[0].column_by_name("x").unwrap();

        // `x` is an identity-partition column, materialized by the reader as a plain
        // Int64 constant from the partition metadata (value 1), matching the scan schema.
        let int64_arr = decode_int64_column(col);
        assert_eq!(int64_arr.value(0), 1);
    }

    #[tokio::test]
    async fn test_open_parquet_no_deletions_by_separate_reader() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Create table scan for current snapshot and plan files
        let table_scan = fixture
            .table
            .scan()
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let mut plan_task: Vec<_> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(plan_task.len(), 2);

        let reader = ArrowReaderBuilder::new(fixture.table.file_io().clone()).build();
        let batch_stream = reader
            .clone()
            .read(Box::pin(stream::iter(vec![Ok(plan_task.remove(0))])))
            .unwrap();
        let batch_1: Vec<_> = batch_stream.try_collect().await.unwrap();

        let reader = ArrowReaderBuilder::new(fixture.table.file_io().clone()).build();
        let batch_stream = reader
            .read(Box::pin(stream::iter(vec![Ok(plan_task.remove(0))])))
            .unwrap();
        let batch_2: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batch_1, batch_2);
    }

    // ---- name-mapping scan wiring (C-5) ----

    /// The mapping used by the name-mapping pins: `x` to field id 1, `y` to field id 2. Written
    /// in the kebab-case JSON Java `NameMappingParser` emits.
    pub const NAME_MAPPING_X1_Y2: &str =
        r#"[{"field-id":1,"names":["x"]},{"field-id":2,"names":["y"]}]"#;

    /// C-5(a): a valid `schema.name-mapping.default` property is parsed once per plan and threaded
    /// onto EVERY produced task, with the parsed CONTENT (not merely `is_some`).
    #[tokio::test]
    async fn test_plan_threads_name_mapping_onto_every_task() {
        let mut fixture = TableTestFixture::new_with_name_mapping_property(NAME_MAPPING_X1_Y2);
        fixture.setup_unpartitioned_manifest_files().await;

        let tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(!tasks.is_empty(), "fixture must produce at least one task");
        for task in &tasks {
            let mapping = task
                .name_mapping
                .as_ref()
                .expect("every planned task carries the parsed name mapping");
            let fields = mapping.fields();
            assert_eq!(fields.len(), 2, "mapping must have both mapped fields");
            assert_eq!(fields[0].field_id(), Some(1));
            assert_eq!(fields[0].names().to_vec(), vec!["x".to_string()]);
            assert_eq!(fields[1].field_id(), Some(2));
            assert_eq!(fields[1].names().to_vec(), vec!["y".to_string()]);
        }
    }

    /// C-5(b): with NO name-mapping property the tasks carry `None` (the position-fallback path is
    /// left untouched).
    #[tokio::test]
    async fn test_plan_absent_name_mapping_property_yields_none() {
        let mut fixture = TableTestFixture::new_unpartitioned();
        fixture.setup_unpartitioned_manifest_files().await;

        let tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(!tasks.is_empty(), "fixture must produce at least one task");
        for task in &tasks {
            assert!(
                task.name_mapping.is_none(),
                "an absent property must leave name_mapping None"
            );
        }
    }

    /// An unparsable name-mapping property must be a loud typed error that names the property,
    /// never a silent `None`.
    ///
    /// Java `NameMappingParser.fromJson` throws on malformed JSON, an empty value and a
    /// whitespace-only value. This pins all three.
    #[tokio::test]
    async fn test_invalid_name_mapping_property_is_loud_typed_error() {
        // `build()` parses the property (once per plan), so an unparsable value errors there.
        for bad in ["{ this is not a valid name mapping", "", "   "] {
            let fixture = TableTestFixture::new_with_name_mapping_property(bad);

            let err = fixture.table.scan().build().err().unwrap_or_else(|| {
                panic!(
                    "an unparsable name-mapping property ({bad:?}) must fail the scan build loudly"
                )
            });

            assert_eq!(
                err.kind(),
                repark_iceberg_error::ErrorKind::DataInvalid,
                "value = {bad:?}"
            );
            assert!(
                err.to_string()
                    .contains(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING),
                "the error must name the offending property (value = {bad:?}), got: {err}"
            );
        }
    }

    /// An id-less parquet with reversed physical column order must scan to the correct columns
    /// through the name mapping. This drives the full plan and read path.
    ///
    /// Mutation this catches: hardcoding `name_mapping: None`. A positional fallback then reads
    /// `y`'s values into `x`.
    #[tokio::test]
    async fn test_scan_applies_name_mapping_to_id_less_parquet() {
        let mut fixture = TableTestFixture::new_with_name_mapping_property(NAME_MAPPING_X1_Y2);
        fixture.setup_name_mapping_manifest_files().await;

        let table_scan = fixture.table.scan().select(["x", "y"]).build().unwrap();

        // Wiring: the single planned task carries the parsed mapping.
        let tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1, "single-entry manifest yields one task");
        assert!(
            tasks[0].name_mapping.is_some(),
            "the planned task must carry the name mapping"
        );

        // End-to-end read: the reversed ID-less parquet must map to the CORRECT columns.
        let batches: Vec<RecordBatch> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(!batches.is_empty(), "scan must return at least one batch");

        let x = decode_int64_column(batches[0].column_by_name("x").unwrap());
        let y = decode_int64_column(batches[0].column_by_name("y").unwrap());

        // Under the name mapping, `x` resolves to the physical `x` column (all 1s). Under a
        // positional fallback `x` would read physical column 0 (`y` = 20,30,40,50) — that contrast
        // is the pin: these exact-value asserts are what a re-hardcoded `None` breaks.
        assert_eq!(
            x.values(),
            &[1, 1, 1, 1],
            "x must be the mapped physical x column (all 1s), not the positional y column"
        );
        assert_eq!(
            y.values(),
            &[20, 30, 40, 50],
            "y must be the mapped physical y column"
        );
    }

    /// Projecting only `x` out of the reversed id-less parquet must still read the physical `x`
    /// column, not physical column 0.
    ///
    /// Mutation this catches: a positional projection mask. It would select physical column 0 by
    /// `field_id - 1` and read `y`.
    #[tokio::test]
    async fn test_scan_name_mapping_subset_projection_reads_correct_physical_column() {
        let mut fixture = TableTestFixture::new_with_name_mapping_property(NAME_MAPPING_X1_Y2);
        fixture.setup_name_mapping_manifest_files().await;

        let table_scan = fixture.table.scan().select(["x"]).build().unwrap();
        let batches: Vec<RecordBatch> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(!batches.is_empty(), "scan must return at least one batch");

        let x = decode_int64_column(batches[0].column_by_name("x").unwrap());
        assert_eq!(
            x.values(),
            &[1, 1, 1, 1],
            "subset-projected x must resolve to the physical x column by field id"
        );
    }

    #[tokio::test]
    async fn test_open_parquet_with_projection() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Create table scan for current snapshot and plan files
        let table_scan = fixture
            .table
            .scan()
            .select(["x", "z"])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_columns(), 2);

        let col1 = batches[0].column_by_name("x").unwrap();
        // `x` is an identity-partition constant materialized from partition metadata
        // (value 1) as a plain Int64 column matching the declared scan schema.
        let int64_arr = decode_int64_column(col1);
        assert_eq!(int64_arr.value(0), 1);

        let col2 = batches[0].column_by_name("z").unwrap();
        let int64_arr = col2.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int64_arr.value(0), 3);

        // test empty scan
        let table_scan = fixture.table.scan().select_empty().build().unwrap();
        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_columns(), 0);
        assert_eq!(batches[0].num_rows(), 1024);
    }

    /// An identity-partition column's value comes from partition metadata, not from the data file.
    /// The fixture's parquet `x` is `[1; 1024]` and its partition value is 999, so the scan must
    /// return 999. The output must also be a plain `Int64Array`, not run-end-encoded.
    #[tokio::test]
    async fn test_identity_partition_column_value_comes_from_metadata_not_file() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files_partition_value_differs().await;

        let table_scan = fixture.table.scan().select(["x", "y"]).build().unwrap();
        let batches: Vec<_> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(total_rows, 1024);

        for batch in &batches {
            let x_col = batch.column_by_name("x").unwrap();
            // EXACT physical type: a plain Int64 column (the declared scan-schema type),
            // never RunEndEncoded.
            assert_eq!(
                x_col.data_type(),
                &arrow_schema::DataType::Int64,
                "identity-partition `x` must be a plain Int64 column, not REE"
            );
            let x = x_col.as_any().downcast_ref::<Int64Array>().unwrap();
            for index in 0..x.len() {
                assert_eq!(
                    x.value(index),
                    999,
                    "x must be the PARTITION metadata value (999), not the file value (1)"
                );
            }
            // `y` is NOT a partition column, so it is read from the file unchanged.
            let y = batch.column_by_name("y").unwrap();
            let y = y.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(y.value(0), 2);
        }
    }

    /// Each data file's identity-partition constants must be materialized under that file's own
    /// spec, resolved from its manifest's `partition_spec_id`.
    ///
    /// Both files share the same parquet bytes, so a correct scan returns:
    ///
    /// | File | Constant | Read from file |
    /// |---|---|---|
    /// | spec 0 | `x = 777` | `y = 2` |
    /// | spec 1 | `y = 888` | `x = 1` |
    ///
    /// A scan that used one shared spec for both files cannot produce this.
    #[tokio::test]
    async fn test_multispec_scan_materializes_each_file_constant_under_its_own_spec() {
        let mut fixture = TableTestFixture::new_with_two_identity_specs();
        fixture.setup_two_identity_spec_manifests().await;

        let table_scan = fixture.table.scan().select(["x", "y"]).build().unwrap();
        let batches: Vec<_> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // Each batch corresponds to one file; identify which spec produced it by its
        // constant column, then assert the OTHER column was read from the file.
        let mut saw_spec_zero_file = false;
        let mut saw_spec_one_file = false;
        for batch in &batches {
            let x = decode_int64_column(batch.column_by_name("x").unwrap());
            let y = decode_int64_column(batch.column_by_name("y").unwrap());

            if x.value(0) == 777 {
                // spec-0 file: x is the constant 777, y read from the file (= 2).
                saw_spec_zero_file = true;
                for index in 0..x.len() {
                    assert_eq!(x.value(index), 777, "spec-0 file: x constant under spec 0");
                }
                assert_eq!(y.value(0), 2, "spec-0 file: y read from file");
            } else {
                // spec-1 file: y is the constant 888, x read from the file (= 1).
                saw_spec_one_file = true;
                for index in 0..y.len() {
                    assert_eq!(y.value(index), 888, "spec-1 file: y constant under spec 1");
                }
                assert_eq!(x.value(0), 1, "spec-1 file: x read from file");
            }
        }
        assert!(
            saw_spec_zero_file && saw_spec_one_file,
            "scan must surface BOTH the spec-0 and spec-1 files (each under its own spec)"
        );
    }

    /// A null identity-partition value, end-to-end through the scan and reader path.
    /// Column-projection rule 4 keeps a null partition value out of the constants map, so it
    /// overrides nothing. This fixture's file holds `x`, so the column resolves to the file value
    /// and does not error, and it keeps its declared scan-schema type.
    #[tokio::test]
    async fn test_identity_partition_null_value_does_not_override_and_does_not_error() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files_null_partition().await;

        let table_scan = fixture.table.scan().select(["x", "y"]).build().unwrap();
        let batches: Vec<_> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(total_rows, 1024);
        for batch in &batches {
            let x_col = batch.column_by_name("x").unwrap();
            // Plain declared scan-schema type, no error from the null partition value.
            assert_eq!(x_col.data_type(), &arrow_schema::DataType::Int64);
            let x = x_col.as_any().downcast_ref::<Int64Array>().unwrap();
            // No override (null is skipped): the file value is read.
            assert_eq!(x.value(0), 1);
            let y = batch.column_by_name("y").unwrap();
            let y = y.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(y.value(0), 2);
        }
    }

    #[tokio::test]
    async fn test_filter_on_arrow_lt() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: y < 3
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("y").less_than(Datum::long(3));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_rows(), 512);

        let col = batches[0].column_by_name("x").unwrap();
        // `x` is an identity-partition constant (run-end-encoded); decode it.
        let int64_arr = decode_int64_column(col);
        assert_eq!(int64_arr.value(0), 1);

        let col = batches[0].column_by_name("y").unwrap();
        let int64_arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int64_arr.value(0), 2);
    }

    /// Full-path pins for `is_nan` and `not_nan` over both float widths, asserted by the `x` row
    /// set. `is_nan` must return only the NaN row. `not_nan` must keep the finite and the NULL
    /// rows, because Java `NaNUtil.isNaN(null)` is false.
    ///
    /// `2.parquet` was written before the float columns existed, so it pins the missing-column
    /// arms. Its rows must never surface under `is_nan`, and must all surface under `not_nan`.
    #[tokio::test]
    async fn test_filter_on_arrow_is_nan_not_nan_full_path() {
        let mut fixture = TableTestFixture::new_nan_floats();
        fixture.setup_nan_manifest_files().await;

        // (filter, expected x row set, the filtered float column when the survivors must all
        //  be NaN — the content proof for the `is_nan` direction)
        let cases: Vec<(Predicate, Vec<i64>, Option<&str>)> = vec![
            (Reference::new("dbl_nan").is_nan(), vec![1], Some("dbl_nan")),
            (
                Reference::new("dbl_nan").is_not_nan(),
                vec![2, 3, 4, 100, 200],
                None,
            ),
            (Reference::new("flt_nan").is_nan(), vec![1], Some("flt_nan")),
            (
                Reference::new("flt_nan").is_not_nan(),
                vec![2, 3, 4, 100, 200],
                None,
            ),
        ];

        for (predicate, expected_x, nan_column) in cases {
            let predicate_display = format!("{predicate}");
            let table_scan = fixture
                .table
                .scan()
                .select(["x", "dbl_nan", "flt_nan"])
                .with_filter(predicate)
                .build()
                .expect("build the NaN filter scan");
            let batches: Vec<_> = table_scan
                .to_arrow()
                .await
                .expect("open the arrow stream")
                .try_collect()
                .await
                .expect("collect the filtered batches");

            let mut x_values: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    let col = batch
                        .column_by_name("x")
                        .expect("scan output carries the x column");
                    decode_int64_column(col)
                        .iter()
                        .map(|value| value.expect("x is a required column"))
                        .collect::<Vec<_>>()
                })
                .collect();
            x_values.sort_unstable();
            assert_eq!(x_values, expected_x, "filter `{predicate_display}`");

            if let Some(nan_column_name) = nan_column {
                for batch in &batches {
                    let col = batch
                        .column_by_name(nan_column_name)
                        .expect("scan output carries the filtered float column");
                    let doubles = arrow_cast::cast::cast(col, &arrow_schema::DataType::Float64)
                        .expect("float column casts to Float64");
                    let doubles = doubles
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .expect("cast yields a Float64Array");
                    for row in 0..doubles.len() {
                        assert!(
                            doubles.is_valid(row) && doubles.value(row).is_nan(),
                            "every row surviving `{predicate_display}` must be NaN"
                        );
                    }
                }
            }
        }
    }

    /// Full-path pins for the null-semantics family under Java's nulls-first total order.
    /// `2.parquet` was written before `dbl_nan` existed, so that column is absent there. `!=` must
    /// keep the NULL cell and the whole schema-evolved file.
    #[tokio::test]
    async fn test_filter_on_arrow_nulls_first_neq_lt_lteq_full_path() {
        let mut fixture = TableTestFixture::new_nan_floats();
        fixture.setup_nan_manifest_files().await;

        let cases: Vec<(Predicate, Vec<i64>)> = vec![
            (
                Reference::new("dbl_nan").not_equal_to(Datum::double(100.5)),
                vec![1, 3, 4, 100, 200],
            ),
            (
                Reference::new("dbl_nan").less_than(Datum::double(200.0)),
                vec![2, 3, 4, 100, 200],
            ),
            (
                Reference::new("dbl_nan").less_than_or_equal_to(Datum::double(100.5)),
                vec![2, 3, 4, 100, 200],
            ),
        ];

        for (predicate, expected_x) in cases {
            let predicate_display = format!("{predicate}");
            let table_scan = fixture
                .table
                .scan()
                .select(["x", "dbl_nan"])
                .with_filter(predicate)
                .build()
                .expect("build the nulls-first filter scan");
            let batches: Vec<_> = table_scan
                .to_arrow()
                .await
                .expect("open the arrow stream")
                .try_collect()
                .await
                .expect("collect the filtered batches");

            let mut x_values: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    let col = batch
                        .column_by_name("x")
                        .expect("scan output carries the x column");
                    decode_int64_column(col)
                        .iter()
                        .map(|value| value.expect("x is a required column"))
                        .collect::<Vec<_>>()
                })
                .collect();
            x_values.sort_unstable();
            assert_eq!(x_values, expected_x, "filter `{predicate_display}`");
        }
    }

    #[tokio::test]
    async fn test_filter_on_arrow_gt_eq() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: y >= 5
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("y").greater_than_or_equal_to(Datum::long(5));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_rows(), 12);

        let col = batches[0].column_by_name("x").unwrap();
        // `x` is an identity-partition constant (run-end-encoded); decode it.
        let int64_arr = decode_int64_column(col);
        assert_eq!(int64_arr.value(0), 1);

        let col = batches[0].column_by_name("y").unwrap();
        let int64_arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int64_arr.value(0), 5);
    }

    #[tokio::test]
    async fn test_filter_double_eq() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: dbl == 150.0
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("dbl").equal_to(Datum::double(150.0f64));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 12);

        let col = batches[0].column_by_name("dbl").unwrap();
        let f64_arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(f64_arr.value(1), 150.0f64);
    }

    #[tokio::test]
    async fn test_filter_int_eq() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: i32 == 150
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("i32").equal_to(Datum::int(150i32));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 12);

        let col = batches[0].column_by_name("i32").unwrap();
        let i32_arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(i32_arr.value(1), 150i32);
    }

    #[tokio::test]
    async fn test_filter_long_eq() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: i64 == 150
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("i64").equal_to(Datum::long(150i64));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 12);

        let col = batches[0].column_by_name("i64").unwrap();
        let i64_arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i64_arr.value(1), 150i64);
    }

    #[tokio::test]
    async fn test_filter_bool_eq() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: bool == true
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("bool").equal_to(Datum::bool(true));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 512);

        let col = batches[0].column_by_name("bool").unwrap();
        let bool_arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(bool_arr.value(1));
    }

    #[tokio::test]
    async fn test_filter_on_arrow_is_null() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: y is null
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("y").is_null();
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();
        assert_eq!(batches.len(), 0);
    }

    #[tokio::test]
    async fn test_filter_on_arrow_is_not_null() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: y is not null
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("y").is_not_null();
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();
        assert_eq!(batches[0].num_rows(), 1024);
    }

    #[tokio::test]
    async fn test_filter_on_arrow_lt_and_gt() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: y < 5 AND z >= 4
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("y")
            .less_than(Datum::long(5))
            .and(Reference::new("z").greater_than_or_equal_to(Datum::long(4)));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();
        assert_eq!(batches[0].num_rows(), 500);

        let col = batches[0].column_by_name("x").unwrap();
        // `x` is an identity-partition constant (run-end-encoded); decode it to the
        // logical flat array before comparing.
        let expected_x = Int64Array::from_iter_values(vec![1; 500]);
        assert_eq!(decode_int64_column(col), expected_x);

        let col = batches[0].column_by_name("y").unwrap();
        let mut values = vec![];
        values.append(vec![3; 200].as_mut());
        values.append(vec![4; 300].as_mut());
        let expected_y = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
        assert_eq!(col, &expected_y);

        let col = batches[0].column_by_name("z").unwrap();
        let expected_z = Arc::new(Int64Array::from_iter_values(vec![4; 500])) as ArrayRef;
        assert_eq!(col, &expected_z);
    }

    #[tokio::test]
    async fn test_filter_on_arrow_lt_or_gt() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: y < 5 AND z >= 4
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("y")
            .less_than(Datum::long(5))
            .or(Reference::new("z").greater_than_or_equal_to(Datum::long(4)));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();
        assert_eq!(batches[0].num_rows(), 1024);

        let col = batches[0].column_by_name("x").unwrap();
        // `x` is an identity-partition constant (run-end-encoded); decode it to the
        // logical flat array before comparing.
        let expected_x = Int64Array::from_iter_values(vec![1; 1024]);
        assert_eq!(decode_int64_column(col), expected_x);

        let col = batches[0].column_by_name("y").unwrap();
        let mut values = vec![2; 512];
        values.append(vec![3; 200].as_mut());
        values.append(vec![4; 300].as_mut());
        values.append(vec![5; 12].as_mut());
        let expected_y = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
        assert_eq!(col, &expected_y);

        let col = batches[0].column_by_name("z").unwrap();
        let mut values = vec![3; 512];
        values.append(vec![4; 512].as_mut());
        let expected_z = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
        assert_eq!(col, &expected_z);
    }

    // ---- Residual wiring (Phase 3, Increment 2) ----
    //
    // Each `FileScanTask` must carry the PARTITION-REDUCED residual of the scan
    // filter (Java `BaseFileScanTask.residual()` = `residuals.residualFor(
    // file.partition())`), not the full snapshot filter, and the file's partition
    // spec (resolving the old `partition_spec: None` TODO). These tests pin both,
    // plus result-equivalence: filtering rows with the residual yields the SAME
    // rows as the full filter would, because every row in a file shares the file's
    // single partition.
    //
    // The shared `TableTestFixture` is partitioned by `identity(x)` with partition
    // value `x == 1` on every live file (consistent with the parquet `x` column).

    /// Plans the files of a filtered scan over the shared fixture and returns the
    /// resulting tasks, sorted by data-file path for deterministic assertions.
    async fn plan_filtered_tasks(predicate: Predicate) -> Vec<FileScanTask> {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let table_scan = fixture.table.scan().with_filter(predicate).build().unwrap();

        let mut tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        tasks.sort_by_key(|task| task.data_file_path.to_string());
        tasks
    }

    #[tokio::test]
    async fn test_task_predicate_is_partition_reduced_residual_not_full_filter() {
        // The identity partition implies the `x == 1` leaf for every live file, so the residual
        // must drop it and leave only `y > 0`. Leaving `predicate` as the full filter fails.
        let filter = Reference::new("x")
            .equal_to(Datum::long(1))
            .and(Reference::new("y").greater_than(Datum::long(0)));
        let tasks = plan_filtered_tasks(filter).await;

        // Two live files (1.parquet, 3.parquet), both in partition x == 1.
        assert_eq!(tasks.len(), 2);

        let expected_residual = Reference::new("y")
            .greater_than(Datum::long(0))
            .bind(tasks[0].schema.clone(), true)
            .unwrap();
        for task in &tasks {
            assert_eq!(
                task.predicate.as_deref(),
                Some(&expected_residual),
                "task predicate must be the reduced residual `y > 0`, not the full \
                 `x == 1 AND y > 0` filter"
            );
        }
        // FK2.1: co-partition residual memo ⇒ Arc identity shared across both live files.
        assert!(
            Arc::ptr_eq(
                tasks[0].predicate.as_ref().expect("residual set"),
                tasks[1].predicate.as_ref().expect("residual set"),
            ),
            "co-partition files must Arc-share the reduced residual (not deep-clone per file)"
        );
    }

    #[tokio::test]
    async fn test_task_predicate_residual_is_always_true_when_filter_fully_implied() {
        // Filter `x == 1` is ENTIRELY decided by the partition (x == 1) for every
        // live file → the residual is `AlwaysTrue` (no per-row filtering needed).
        let filter = Reference::new("x").equal_to(Datum::long(1));
        let tasks = plan_filtered_tasks(filter).await;

        assert_eq!(tasks.len(), 2);
        for task in &tasks {
            assert_eq!(
                task.predicate.as_deref(),
                Some(&BoundPredicate::AlwaysTrue),
                "a filter fully implied by the partition must reduce to AlwaysTrue"
            );
        }
        // Residual memo Arc-clones onto co-partition tasks (same partition
        // x==1 ⇒ same Arc identity; deep clone would allocate distinct AlwaysTrue Arcs).
        assert!(
            Arc::ptr_eq(
                tasks[0].predicate.as_ref().expect("residual set"),
                tasks[1].predicate.as_ref().expect("residual set"),
            ),
            "co-partition files must Arc-share the memoized residual"
        );
    }

    #[tokio::test]
    async fn test_residual_uses_files_own_spec_not_the_table_default_spec() {
        // After partition evolution an older manifest's spec id differs from the table default.
        // The residual and the threaded spec must come from the file's own spec. Here the file
        // sits under `identity(x)` while the default is unpartitioned.
        //
        // Under filter `x == 1` the file's own spec reduces the residual to `AlwaysTrue`. The
        // default spec reduces nothing. Using the default fails both assertions.
        let mut fixture = TableTestFixture::new_with_evolved_default_spec();
        fixture.setup_manifest_files_under_spec_zero().await;

        let filter = Reference::new("x").equal_to(Datum::long(1));
        let table_scan = fixture.table.scan().with_filter(filter).build().unwrap();
        let tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(tasks.len(), 1);
        let task = &tasks[0];

        // The file's own `identity(x)` spec reduces the residual to `AlwaysTrue`. The
        // unpartitioned default would reduce nothing, so this assertion pins which spec is used.
        assert_eq!(
            task.predicate.as_deref(),
            Some(&BoundPredicate::AlwaysTrue),
            "residual must be reduced by the file's own identity(x) spec (0), not \
             the unpartitioned default spec (1)"
        );
    }

    #[tokio::test]
    async fn test_residual_scan_result_equivalent_to_full_filter_identity_partition() {
        // Result-equivalence on the identity-partitioned table. The filter mixes a
        // partition-implied leaf with a data-column leaf, so the residual drops `x == 1` and
        // keeps `y < 3`.
        //
        // `x == 1` holds for every row, so the two filters are equivalent. `y < 3` selects 512
        // rows in each of the two live files, 1024 in total.
        let filter = Reference::new("x")
            .equal_to(Datum::long(1))
            .and(Reference::new("y").less_than(Datum::long(3)));

        // First confirm the per-task residual is genuinely the REDUCED form
        // (`y < 3`), so the read below exercises the residual path, not the full
        // filter.
        let tasks = plan_filtered_tasks(filter.clone()).await;
        assert_eq!(tasks.len(), 2);
        let expected_residual = Reference::new("y")
            .less_than(Datum::long(3))
            .bind(tasks[0].schema.clone(), true)
            .unwrap();
        assert_eq!(tasks[0].predicate.as_deref(), Some(&expected_residual));

        // Now read through the residual and assert the known-correct row set.
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let table_scan = fixture
            .table
            .scan()
            .with_filter(filter)
            .with_row_selection_enabled(true)
            .build()
            .unwrap();
        let batches: Vec<_> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            total_rows, 1024,
            "y < 3 selects the 512 y == 2 rows in each of the 2 live files"
        );
        for batch in &batches {
            // Every selected row has x == 1 (the partition value) and y == 2.
            let x = decode_int64_column(batch.column_by_name("x").unwrap());
            for index in 0..x.len() {
                assert_eq!(x.value(index), 1);
            }
            let y = batch.column_by_name("y").unwrap();
            let y = y.as_any().downcast_ref::<Int64Array>().unwrap();
            for index in 0..y.len() {
                assert_eq!(y.value(index), 2);
            }
        }
    }

    #[tokio::test]
    async fn test_unpartitioned_table_keeps_full_filter_as_task_predicate() {
        // On an unpartitioned table the residual equals the full filter — no
        // reduction — so `task.predicate` must be the full bound filter unchanged.
        let mut fixture = TableTestFixture::new_unpartitioned();
        fixture.setup_unpartitioned_manifest_files().await;

        let filter = Reference::new("y")
            .greater_than(Datum::long(0))
            .and(Reference::new("z").less_than(Datum::long(5)));
        let table_scan = fixture
            .table
            .scan()
            .with_filter(filter.clone())
            .build()
            .unwrap();
        let tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(!tasks.is_empty());
        let expected = filter.bind(tasks[0].schema.clone(), true).unwrap();
        for task in &tasks {
            assert_eq!(
                task.predicate.as_deref(),
                Some(&expected),
                "an unpartitioned table's residual is the full filter, unchanged"
            );
        }
    }

    #[tokio::test]
    async fn test_no_filter_scan_leaves_task_predicate_none() {
        // A scan with no row filter has no residual evaluator → no per-task
        // predicate (behavior unchanged from before the wiring).
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let table_scan = fixture.table.scan().build().unwrap();
        let tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(tasks.len(), 2);
        for task in &tasks {
            assert_eq!(task.predicate, None);
        }
    }

    /// COW MERGE target-scan mode: plan-time prune only, no residual on tasks.
    ///
    /// `with_filter` would attach a residual that drops co-located survivors.
    /// `with_file_prune_only` must prune the same files and leave `predicate` as `None`.
    #[tokio::test]
    async fn test_file_prune_only_prunes_files_but_attaches_no_residual() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_two_data_manifests_distinct_partitions().await;

        let prune = Reference::new("x").equal_to(Datum::long(1));

        let filtered_tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_filter(prune.clone())
            .build()
            .expect("build with_filter")
            .plan_files()
            .await
            .expect("plan with_filter")
            .try_collect()
            .await
            .expect("collect with_filter");

        let prune_only_tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_file_prune_only(prune)
            .build()
            .expect("build with_file_prune_only")
            .plan_files()
            .await
            .expect("plan with_file_prune_only")
            .try_collect()
            .await
            .expect("collect with_file_prune_only");

        // Same surviving file set as full filter (partition prune of x==2).
        assert_eq!(filtered_tasks.len(), 1, "with_filter keeps only x==1 file");
        assert_eq!(
            prune_only_tasks.len(),
            1,
            "with_file_prune_only keeps the same file set"
        );
        assert_eq!(
            filtered_tasks[0].data_file_path, prune_only_tasks[0].data_file_path,
            "prune-only and filter must select the same surviving path"
        );
        assert!(
            filtered_tasks[0].data_file_path.ends_with("p1.parquet"),
            "x==1 file survives"
        );

        // Full filter attaches a residual; prune-only must not.
        assert!(
            filtered_tasks[0].predicate.is_some(),
            "with_filter attaches residual"
        );
        assert_eq!(
            prune_only_tasks[0].predicate, None,
            "with_file_prune_only must leave task.predicate = None so survivors are kept"
        );
    }

    /// Mutation pin: if file-prune-only incorrectly attached the residual (or used
    /// `with_filter` semantics), an unpartitioned scan of co-located keys would drop
    /// non-matching rows. Pins that ALL rows from surviving files are returned.
    #[tokio::test]
    async fn test_file_prune_only_returns_all_rows_in_surviving_files() {
        // Unpartitioned fixture: residual == full filter under with_filter. Filter y == 2
        // would drop y == 3 rows on the residual path; prune-only must keep every row in
        // the file (metrics cannot drop a mixed-y file).
        let mut fixture = TableTestFixture::new_unpartitioned();
        fixture.setup_unpartitioned_manifest_files().await;

        let filter = Reference::new("y").equal_to(Datum::long(2));

        let residual_scan = fixture
            .table
            .scan()
            .with_filter(filter.clone())
            .with_row_selection_enabled(true)
            .build()
            .expect("build residual scan");
        let residual_batches: Vec<_> = residual_scan
            .to_arrow()
            .await
            .expect("to_arrow residual")
            .try_collect()
            .await
            .expect("collect residual");
        let residual_rows: usize = residual_batches.iter().map(|b| b.num_rows()).sum();

        let prune_scan = fixture
            .table
            .scan()
            .with_file_prune_only(filter)
            .with_row_selection_enabled(true)
            .build()
            .expect("build prune-only scan");
        let prune_batches: Vec<_> = prune_scan
            .to_arrow()
            .await
            .expect("to_arrow prune-only")
            .try_collect()
            .await
            .expect("collect prune-only");
        let prune_rows: usize = prune_batches.iter().map(|b| b.num_rows()).sum();

        // Fixture files carry y in {2, 3} (and more); residual filter keeps only y==2.
        assert!(
            residual_rows > 0,
            "residual path must still return matching rows"
        );
        assert!(
            prune_rows > residual_rows,
            "prune-only must keep co-located non-matching rows (got prune={prune_rows} residual={residual_rows})"
        );

        // Explicit COW survivor class: some y != 2 rows must appear under prune-only.
        let mut saw_non_match = false;
        for batch in &prune_batches {
            let y = batch
                .column_by_name("y")
                .expect("y column")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("y Int64");
            for i in 0..y.len() {
                if y.value(i) != 2 {
                    saw_non_match = true;
                    break;
                }
            }
            if saw_non_match {
                break;
            }
        }
        assert!(
            saw_non_match,
            "prune-only scan must surface at least one y!=2 survivor row in a surviving file"
        );
    }

    /// Last-call wins: `with_filter` after `with_file_prune_only` restores residual mode.
    #[tokio::test]
    async fn test_with_filter_after_file_prune_only_restores_residual() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_two_data_manifests_distinct_partitions().await;

        let pred = Reference::new("x").equal_to(Datum::long(1));
        let tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_file_prune_only(pred.clone())
            .with_filter(pred)
            .build()
            .expect("build")
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");

        assert_eq!(tasks.len(), 1);
        assert!(
            tasks[0].predicate.is_some(),
            "with_filter last must re-enable residual attachment"
        );
    }

    /// Reverse last-call: `with_file_prune_only` after `with_filter` clears residual mode
    /// (the COW-relevant order when a helper first sets a generic filter).
    #[tokio::test]
    async fn test_file_prune_only_after_with_filter_clears_residual() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_two_data_manifests_distinct_partitions().await;

        let pred = Reference::new("x").equal_to(Datum::long(1));
        let tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_filter(pred.clone())
            .with_file_prune_only(pred)
            .build()
            .expect("build")
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");

        assert_eq!(tasks.len(), 1);
        assert_eq!(
            tasks[0].predicate, None,
            "with_file_prune_only last must clear residual attachment"
        );
    }

    /// Prune-only must still prune by inclusive metrics. Two unpartitioned files carry disjoint
    /// `y` bounds, so `y == 2` must drop one by metrics, keep the other, and attach no residual.
    ///
    /// Mutation this catches: clearing `bound_predicates` on the residual-skip path. Both files
    /// would then survive.
    #[tokio::test]
    async fn test_file_prune_only_still_applies_inclusive_metrics_prune() {
        let fixture = TableTestFixture::new_unpartitioned();
        let current_snapshot = fixture.table.metadata().current_snapshot().unwrap();
        let current_schema = current_snapshot.schema(fixture.table.metadata()).unwrap();
        let current_partition_spec = fixture.table.metadata().default_partition_spec();

        // field id 2 = y in the fixture schema
        let y_field_id = 2i32;
        let mut writer = ManifestWriterBuilder::new(
            fixture.next_manifest_file(),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_data();

        for (name, lo, hi) in [
            ("metrics_y_low.parquet", 1i64, 3i64),
            ("metrics_y_high.parquet", 10i64, 20i64),
        ] {
            let path = format!("{}/{}", &fixture.table_location, name);
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(path)
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(100)
                                .record_count(10)
                                .partition(Struct::empty())
                                .lower_bounds(HashMap::from([(y_field_id, Datum::long(lo))]))
                                .upper_bounds(HashMap::from([(y_field_id, Datum::long(hi))]))
                                .build()
                                .expect("data file"),
                        )
                        .build(),
                )
                .expect("add entry");
        }
        let data_manifest = writer.write_manifest_file().await.expect("write manifest");
        let mut manifest_list_write = ManifestListWriter::v2(
            fixture
                .table
                .file_io()
                .new_output(current_snapshot.manifest_list())
                .expect("manifest list output"),
            current_snapshot.snapshot_id(),
            current_snapshot.parent_snapshot_id(),
            current_snapshot.sequence_number(),
        );
        manifest_list_write
            .add_manifests(vec![data_manifest].into_iter())
            .expect("add manifests");
        manifest_list_write.close().await.expect("close list");

        let tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_file_prune_only(Reference::new("y").equal_to(Datum::long(2)))
            .build()
            .expect("build")
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");

        assert_eq!(
            tasks.len(),
            1,
            "inclusive metrics must drop metrics_y_high under prune-only"
        );
        assert!(
            tasks[0].data_file_path.ends_with("metrics_y_low.parquet"),
            "surviving path = low-y bounds file, got {}",
            tasks[0].data_file_path
        );
        assert_eq!(
            tasks[0].predicate, None,
            "metrics prune must not re-attach residual under prune-only"
        );
    }

    /// BatchScan forwards with_file_prune_only (residual none).
    #[tokio::test]
    async fn test_batch_scan_file_prune_only_forwards() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_two_data_manifests_distinct_partitions().await;

        let tasks: Vec<FileScanTask> = fixture
            .table
            .batch_scan()
            .with_file_prune_only(Reference::new("x").equal_to(Datum::long(1)))
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].predicate, None);
    }

    /// Mutation pin for cycle-1 case_sensitive bind fix: wrong-cased column name must
    /// bind under `.with_case_sensitive(false)` for both filter modes. Reverting
    /// `bind(..., self.case_sensitive)` to `bind(..., true)` makes `build()` fail.
    #[tokio::test]
    async fn test_case_insensitive_bind_works_for_filter_and_file_prune_only() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_two_data_manifests_distinct_partitions().await;

        // Schema field is lowercase `x`; Reference uses uppercase `X`.
        let wrong_case = Reference::new("X").equal_to(Datum::long(1));

        let residual_tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_case_sensitive(false)
            .with_filter(wrong_case.clone())
            .build()
            .expect("case-insensitive with_filter must bind")
            .plan_files()
            .await
            .expect("plan filter")
            .try_collect()
            .await
            .expect("collect filter");
        assert_eq!(residual_tasks.len(), 1);
        assert!(residual_tasks[0].predicate.is_some());

        let prune_tasks: Vec<FileScanTask> = fixture
            .table
            .scan()
            .with_case_sensitive(false)
            .with_file_prune_only(wrong_case)
            .build()
            .expect("case-insensitive with_file_prune_only must bind")
            .plan_files()
            .await
            .expect("plan prune")
            .try_collect()
            .await
            .expect("collect prune");
        assert_eq!(prune_tasks.len(), 1);
        assert_eq!(prune_tasks[0].predicate, None);
    }

    /// Polarity pin: `case_sensitive=true` must reject wrong-cased references at `build()`.
    /// Guards against a hollow fix that hardcodes `bind(..., false)` forever.
    #[tokio::test]
    async fn test_case_sensitive_true_rejects_wrong_case_filter_and_prune_only() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_two_data_manifests_distinct_partitions().await;

        let wrong_case = Reference::new("X").equal_to(Datum::long(1));

        let filter_err = fixture
            .table
            .scan()
            .with_case_sensitive(true)
            .with_filter(wrong_case.clone())
            .build()
            .expect_err("case-sensitive with_filter must reject wrong-case column");
        assert!(
            filter_err.to_string().to_lowercase().contains("x")
                || filter_err.to_string().to_lowercase().contains("column")
                || filter_err.to_string().to_lowercase().contains("field"),
            "error should name the missing column, got: {filter_err}"
        );

        let prune_err = fixture
            .table
            .scan()
            .with_case_sensitive(true)
            .with_file_prune_only(wrong_case)
            .build()
            .expect_err("case-sensitive with_file_prune_only must reject wrong-case column");
        assert!(
            prune_err.to_string().to_lowercase().contains("x")
                || prune_err.to_string().to_lowercase().contains("column")
                || prune_err.to_string().to_lowercase().contains("field"),
            "error should name the missing column, got: {prune_err}"
        );
    }

    #[tokio::test]
    async fn test_filter_excluding_the_partition_prunes_the_file_entirely() {
        // No live file sits in partition `x == 999`, so the inclusive projection is false for
        // every file and all are pruned. This is the planning-time face of an `AlwaysFalse`
        // residual.
        let filter = Reference::new("x").equal_to(Datum::long(999));
        let tasks = plan_filtered_tasks(filter).await;
        assert!(
            tasks.is_empty(),
            "no file is in partition x == 999, so all are pruned"
        );
    }

    #[tokio::test]
    async fn test_task_predicate_residual_reduced_on_transform_truncate_partition() {
        // The file sits in the `truncate(x, 100)` bucket 0, so the strict projection of
        // `x < 100` is true and the residual drops that leaf. This proves the wiring reduces a
        // non-identity partition predicate too.
        let mut fixture = TableTestFixture::new_truncate_partitioned();
        fixture.setup_truncate_manifest_files().await;

        let filter = Reference::new("x")
            .less_than(Datum::long(100))
            .and(Reference::new("y").greater_than(Datum::long(0)));
        let table_scan = fixture.table.scan().with_filter(filter).build().unwrap();
        let tasks: Vec<FileScanTask> = table_scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(tasks.len(), 1);
        let expected_residual = Reference::new("y")
            .greater_than(Datum::long(0))
            .bind(tasks[0].schema.clone(), true)
            .unwrap();
        assert_eq!(
            tasks[0].predicate.as_deref(),
            Some(&expected_residual),
            "truncate(x,100)==0 strictly implies x < 100, so the residual is `y > 0`"
        );
    }

    #[tokio::test]
    async fn test_residual_scan_result_equivalent_to_full_filter_truncate_partition() {
        // Result-equivalence on the truncate-partitioned table. Bucket 0 implies `x < 100` for
        // every row, so the residual `y >= 4` selects the same 312 rows as the full filter.
        // The truncate transform is non-identity, so `x` is read from the file.
        let mut fixture = TableTestFixture::new_truncate_partitioned();
        fixture.setup_truncate_manifest_files().await;

        let filter = Reference::new("x")
            .less_than(Datum::long(100))
            .and(Reference::new("y").greater_than_or_equal_to(Datum::long(4)));
        let table_scan = fixture
            .table
            .scan()
            .with_filter(filter)
            .with_row_selection_enabled(true)
            .build()
            .unwrap();
        let batches: Vec<_> = table_scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            total_rows, 312,
            "y >= 4 selects 300 (y==4) + 12 (y==5) rows"
        );
        for batch in &batches {
            // x is read from the data file (1) — NOT a constant, since truncate is
            // non-identity — and every selected row satisfies x < 100 AND y >= 4.
            let x = decode_int64_column(batch.column_by_name("x").unwrap());
            for index in 0..x.len() {
                assert_eq!(x.value(index), 1);
            }
            let y = batch.column_by_name("y").unwrap();
            let y = y.as_any().downcast_ref::<Int64Array>().unwrap();
            for index in 0..y.len() {
                assert!(y.value(index) >= 4);
            }
        }
    }

    #[tokio::test]
    async fn test_filter_on_arrow_startswith() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: a STARTSWITH "Ice"
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("a").starts_with(Datum::string("Ice"));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_rows(), 512);

        let col = batches[0].column_by_name("a").unwrap();
        let string_arr = col.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(string_arr.value(0), "Iceberg");
    }

    #[tokio::test]
    async fn test_filter_on_arrow_not_startswith() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: a NOT STARTSWITH "Ice"
        let mut builder = fixture.table.scan();
        let predicate = Reference::new("a").not_starts_with(Datum::string("Ice"));
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_rows(), 512);

        let col = batches[0].column_by_name("a").unwrap();
        let string_arr = col.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(string_arr.value(0), "Apache");
    }

    #[tokio::test]
    async fn test_filter_on_arrow_in() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: a IN ("Sioux", "Iceberg")
        let mut builder = fixture.table.scan();
        let predicate =
            Reference::new("a").is_in([Datum::string("Sioux"), Datum::string("Iceberg")]);
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_rows(), 512);

        let col = batches[0].column_by_name("a").unwrap();
        let string_arr = col.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(string_arr.value(0), "Iceberg");
    }

    #[tokio::test]
    async fn test_filter_on_arrow_not_in() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Filter: a NOT IN ("Sioux", "Iceberg")
        let mut builder = fixture.table.scan();
        let predicate =
            Reference::new("a").is_not_in([Datum::string("Sioux"), Datum::string("Iceberg")]);
        builder = builder
            .with_filter(predicate)
            .with_row_selection_enabled(true);
        let table_scan = builder.build().unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();

        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_rows(), 512);

        let col = batches[0].column_by_name("a").unwrap();
        let string_arr = col.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(string_arr.value(0), "Apache");
    }

    #[test]
    fn test_file_scan_task_serialize_deserialize() {
        let test_fn = |task: FileScanTask| {
            let serialized = serde_json::to_string(&task).unwrap();
            let deserialized: FileScanTask = serde_json::from_str(&serialized).unwrap();

            assert_eq!(task.data_file_path, deserialized.data_file_path);
            assert_eq!(task.start, deserialized.start);
            assert_eq!(task.length, deserialized.length);
            assert_eq!(task.project_field_ids, deserialized.project_field_ids);
            assert_eq!(task.predicate, deserialized.predicate);
            assert_eq!(task.schema, deserialized.schema);
        };

        // without predicate
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "x",
                    Type::Primitive(PrimitiveType::Binary),
                ))])
                .build()
                .unwrap(),
        );
        let task = FileScanTask {
            data_file_path: Arc::from("data_file_path"),
            file_size_in_bytes: 0,
            start: 0,
            length: 100,
            project_field_ids: Arc::from(vec![1, 2, 3]),
            predicate: None,
            schema: schema.clone(),
            record_count: Some(100),
            file_record_count: Some(100),
            data_file_format: DataFileFormat::Parquet,
            deletes: Arc::from(vec![]),
            partition: None,
            partition_spec: None,
            name_mapping: None,
            case_sensitive: false,
            split_offsets: None,
            first_row_id: None,
            file_sequence_number: None,
        };
        test_fn(task);

        // with predicate
        let task = FileScanTask {
            data_file_path: Arc::from("data_file_path"),
            file_size_in_bytes: 0,
            start: 0,
            length: 100,
            project_field_ids: Arc::from(vec![1, 2, 3]),
            predicate: Some(Arc::new(BoundPredicate::AlwaysTrue)),
            schema,
            record_count: None,
            file_record_count: None,
            data_file_format: DataFileFormat::Avro,
            deletes: Arc::from(vec![]),
            partition: None,
            partition_spec: None,
            name_mapping: None,
            case_sensitive: false,
            split_offsets: None,
            first_row_id: None,
            file_sequence_number: None,
        };
        test_fn(task);
    }

    #[tokio::test]
    async fn test_select_with_file_column() {
        use arrow_array::cast::AsArray;

        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select regular columns plus the _file column
        let table_scan = fixture
            .table
            .scan()
            .select(["x", RESERVED_COL_NAME_FILE])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        // Verify we have 2 columns: x and _file
        assert_eq!(batches[0].num_columns(), 2);

        // Verify the x column exists and has correct data. `x` is an
        // identity-partition constant (run-end-encoded); decode it.
        let x_col = batches[0].column_by_name("x").unwrap();
        let x_arr = decode_int64_column(x_col);
        assert_eq!(x_arr.value(0), 1);

        // Verify the _file column exists
        let file_col = batches[0].column_by_name(RESERVED_COL_NAME_FILE);
        assert!(
            file_col.is_some(),
            "_file column should be present in the batch"
        );

        // Verify the _file column contains a file path
        let file_col = file_col.unwrap();
        assert!(
            matches!(
                file_col.data_type(),
                arrow_schema::DataType::RunEndEncoded(_, _)
            ),
            "_file column should use RunEndEncoded type"
        );

        // Decode the RunArray to verify it contains the file path
        let run_array = file_col
            .as_any()
            .downcast_ref::<arrow_array::RunArray<arrow_array::types::Int32Type>>()
            .expect("_file column should be a RunArray");

        let values = run_array.values();
        let string_values = values.as_string::<i32>();
        assert_eq!(string_values.len(), 1, "Should have a single file path");

        let file_path = string_values.value(0);
        assert!(
            file_path.ends_with(".parquet"),
            "File path should end with .parquet, got: {file_path}"
        );
    }

    #[tokio::test]
    async fn test_select_file_column_position() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select columns in specific order: x, _file, z
        let table_scan = fixture
            .table
            .scan()
            .select(["x", RESERVED_COL_NAME_FILE, "z"])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_columns(), 3);

        // Verify column order: x at position 0, _file at position 1, z at position 2
        let schema = batches[0].schema();
        assert_eq!(schema.field(0).name(), "x");
        assert_eq!(schema.field(1).name(), RESERVED_COL_NAME_FILE);
        assert_eq!(schema.field(2).name(), "z");

        // Verify columns by name also works
        assert!(batches[0].column_by_name("x").is_some());
        assert!(batches[0].column_by_name(RESERVED_COL_NAME_FILE).is_some());
        assert!(batches[0].column_by_name("z").is_some());
    }

    #[tokio::test]
    async fn test_select_file_column_only() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select only the _file column
        let table_scan = fixture
            .table
            .scan()
            .select([RESERVED_COL_NAME_FILE])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        // Should have exactly 1 column
        assert_eq!(batches[0].num_columns(), 1);

        // Verify it's the _file column
        let schema = batches[0].schema();
        assert_eq!(schema.field(0).name(), RESERVED_COL_NAME_FILE);

        // Verify the batch has the correct number of rows
        // The scan reads files 1.parquet and 3.parquet (2.parquet is deleted)
        // Each file has 1024 rows, so total is 2048 rows
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2048);
    }

    #[tokio::test]
    async fn test_file_column_with_multiple_files() {
        use std::collections::HashSet;

        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select x and _file columns
        let table_scan = fixture
            .table
            .scan()
            .select(["x", RESERVED_COL_NAME_FILE])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        // Collect all unique file paths from the batches
        let mut file_paths = HashSet::new();
        for batch in &batches {
            let file_col = batch.column_by_name(RESERVED_COL_NAME_FILE).unwrap();
            let run_array = file_col
                .as_any()
                .downcast_ref::<arrow_array::RunArray<arrow_array::types::Int32Type>>()
                .expect("_file column should be a RunArray");

            let values = run_array.values();
            let string_values = values.as_string::<i32>();
            for i in 0..string_values.len() {
                file_paths.insert(string_values.value(i).to_string());
            }
        }

        // We should have multiple files (the test creates 1.parquet and 3.parquet)
        assert!(!file_paths.is_empty(), "Should have at least one file path");

        // All paths should end with .parquet
        for path in &file_paths {
            assert!(
                path.ends_with(".parquet"),
                "All file paths should end with .parquet, got: {path}"
            );
        }
    }

    #[tokio::test]
    async fn test_file_column_at_start() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select _file at the start
        let table_scan = fixture
            .table
            .scan()
            .select([RESERVED_COL_NAME_FILE, "x", "y"])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_columns(), 3);

        // Verify _file is at position 0
        let schema = batches[0].schema();
        assert_eq!(schema.field(0).name(), RESERVED_COL_NAME_FILE);
        assert_eq!(schema.field(1).name(), "x");
        assert_eq!(schema.field(2).name(), "y");
    }

    #[tokio::test]
    async fn test_file_column_at_end() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select _file at the end
        let table_scan = fixture
            .table
            .scan()
            .select(["x", "y", RESERVED_COL_NAME_FILE])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        assert_eq!(batches[0].num_columns(), 3);

        // Verify _file is at position 2 (the end)
        let schema = batches[0].schema();
        assert_eq!(schema.field(0).name(), "x");
        assert_eq!(schema.field(1).name(), "y");
        assert_eq!(schema.field(2).name(), RESERVED_COL_NAME_FILE);
    }

    #[tokio::test]
    async fn test_select_with_repeated_column_names() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Select with repeated column names - both regular columns and virtual columns
        // Repeated columns should appear multiple times in the result (duplicates are allowed)
        let table_scan = fixture
            .table
            .scan()
            .select([
                "x",
                RESERVED_COL_NAME_FILE,
                "x", // x repeated
                "y",
                RESERVED_COL_NAME_FILE, // _file repeated
                "y",                    // y repeated
            ])
            .with_row_selection_enabled(true)
            .build()
            .unwrap();

        let batch_stream = table_scan.to_arrow().await.unwrap();
        let batches: Vec<_> = batch_stream.try_collect().await.unwrap();

        // Verify we have exactly 6 columns (duplicates are allowed and preserved)
        assert_eq!(
            batches[0].num_columns(),
            6,
            "Should have exactly 6 columns with duplicates"
        );

        let schema = batches[0].schema();

        // Verify columns appear in the exact order requested: x, _file, x, y, _file, y
        assert_eq!(schema.field(0).name(), "x", "Column 0 should be x");
        assert_eq!(
            schema.field(1).name(),
            RESERVED_COL_NAME_FILE,
            "Column 1 should be _file"
        );
        assert_eq!(
            schema.field(2).name(),
            "x",
            "Column 2 should be x (duplicate)"
        );
        assert_eq!(schema.field(3).name(), "y", "Column 3 should be y");
        assert_eq!(
            schema.field(4).name(),
            RESERVED_COL_NAME_FILE,
            "Column 4 should be _file (duplicate)"
        );
        assert_eq!(
            schema.field(5).name(),
            "y",
            "Column 5 should be y (duplicate)"
        );

        // Verify all columns have correct data types. `x` is read from the data file as
        // a plain `Int64` (identity-partition constant materialization is deferred — see
        // `into_file_scan_task`, where `partition_spec` is left `None`).
        assert!(
            matches!(schema.field(0).data_type(), arrow_schema::DataType::Int64),
            "Column x should be a plain Int64 read from the data file"
        );
        assert!(
            matches!(schema.field(2).data_type(), arrow_schema::DataType::Int64),
            "Column x (duplicate) should be a plain Int64 read from the data file"
        );
        assert!(
            matches!(schema.field(3).data_type(), arrow_schema::DataType::Int64),
            "Column y should be Int64"
        );
        assert!(
            matches!(schema.field(5).data_type(), arrow_schema::DataType::Int64),
            "Column y (duplicate) should be Int64"
        );
        assert!(
            matches!(
                schema.field(1).data_type(),
                arrow_schema::DataType::RunEndEncoded(_, _)
            ),
            "_file column should use RunEndEncoded type"
        );
        assert!(
            matches!(
                schema.field(4).data_type(),
                arrow_schema::DataType::RunEndEncoded(_, _)
            ),
            "_file column (duplicate) should use RunEndEncoded type"
        );
    }

    #[tokio::test]
    async fn test_scan_deadlock() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_deadlock_manifests().await;

        // A concurrency limit of 1 sets the channel size to 1. The data manifest has 10 entries,
        // so it blocks the producer, and the delete manifest is never reached.
        let table_scan = fixture
            .table
            .scan()
            .with_concurrency_limit(1)
            .build()
            .unwrap();

        // This should timeout/hang if deadlock exists
        // We can use tokio::time::timeout
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            table_scan
                .plan_files()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
        })
        .await;

        // Assert it finished (didn't timeout)
        assert!(result.is_ok(), "Scan timed out - deadlock detected");
    }

    // BatchScan (Java BatchScan / BatchScanAdapter) — the typed adapter over the SAME pipeline.
    //
    // The contract: `table.batch_scan()` is a thin typed wrapper whose plan_files()/plan_tasks()
    // DELEGATE 1:1 to the TableScan pipeline (Java BatchScanAdapter), plus the three time-travel
    // selectors use_snapshot / use_ref / as_of_time (Java SnapshotScan.useSnapshot/useRef/asOfTime,
    // first-wins mutual exclusion). The fixture's snapshot LOG is
    //   {id 3051729675574597004 @ 1515100955770} then {id 3055729675574597004 @ 1555100955770}
    // with current = 3055729675574597004 and a `test` tag → 3051729675574597004.

    /// Older snapshot-log entry's timestamp (id 3051729675574597004).
    const SNAP1_TS: i64 = 1515100955770;
    /// Newer snapshot-log entry's timestamp (id 3055729675574597004 == current).
    const SNAP2_TS: i64 = 1555100955770;

    /// The canonical group multiset for a list of `CombinedScanTask`s: each group is the SORTED set
    /// of member keys `(path,start,length)`, then the list of groups is sorted (order-insensitive
    /// across groups, duplicate-preserving) — the same comparison contract as the interop oracle.
    fn group_multiset(groups: &[CombinedScanTask]) -> Vec<Vec<String>> {
        let mut out: Vec<Vec<String>> = groups
            .iter()
            .map(|group| {
                let mut members: Vec<String> = group
                    .tasks()
                    .iter()
                    .map(|task| {
                        format!("({},{},{})", task.data_file_path(), task.start, task.length)
                    })
                    .collect();
                members.sort();
                members
            })
            .collect();
        out.sort();
        out
    }

    /// DELEGATION (the crux): `BatchScan::plan_tasks()` must yield the SAME groups as
    /// `TableScan::plan_tasks()` over the same table + the same split knobs. This is the Java
    /// `table.newBatchScan().planTasks() == table.newScan().planTasks()` adapter identity.
    #[tokio::test]
    async fn test_batch_scan_plan_tasks_delegates_to_table_scan() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        // A non-trivial split + bin-pack config so the delegation covers real grouping, not a
        // degenerate single group.
        let table_scan = fixture
            .table
            .scan()
            .with_split_size(500)
            .with_split_lookback(10)
            .with_split_open_file_cost(0)
            .build()
            .unwrap();
        let scan_groups: Vec<CombinedScanTask> = table_scan
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let batch_groups: Vec<CombinedScanTask> = fixture
            .table
            .batch_scan()
            .with_split_size(500)
            .with_split_lookback(10)
            .with_split_open_file_cost(0)
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(
            group_multiset(&batch_groups),
            group_multiset(&scan_groups),
            "BatchScan::plan_tasks must yield the SAME groups as TableScan::plan_tasks (adapter delegation)"
        );
        // Sanity: the fixture actually produces a multi-group plan (otherwise the delegation is
        // vacuously trivial). 7 sub-tasks at target 500 cannot fit in one bin.
        assert!(
            scan_groups.len() > 1,
            "the delegation fixture must produce >1 group (got {})",
            scan_groups.len()
        );
    }

    /// DELEGATION for `plan_files()`: the BatchScan file-scan-task stream must match the TableScan
    /// one (same member keys), since the adapter forwards `planFiles()` 1:1.
    #[tokio::test]
    async fn test_batch_scan_plan_files_delegates_to_table_scan() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let scan_keys: BTreeSet<String> = fixture
            .table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|task| format!("({},{},{})", task.data_file_path(), task.start, task.length))
            .collect();

        let batch_keys: BTreeSet<String> = fixture
            .table
            .batch_scan()
            .plan_files()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|task| format!("({},{},{})", task.data_file_path(), task.start, task.length))
            .collect();

        assert_eq!(
            batch_keys, scan_keys,
            "BatchScan::plan_files must match TableScan::plan_files (adapter delegation)"
        );
        assert!(
            !scan_keys.is_empty(),
            "the fixture must yield file scan tasks"
        );
    }

    /// `batch_scan()` with NO selector reads the table default (current snapshot), like a plain
    /// `scan()` and like Java's `useRef("main")` baseline.
    #[tokio::test]
    async fn test_batch_scan_default_is_current_snapshot() {
        let table = TableTestFixture::new().table;
        let snapshot = table
            .batch_scan()
            .snapshot()
            .unwrap()
            .expect("a current snapshot");
        assert_eq!(snapshot.snapshot_id(), CURRENT_SNAPSHOT_ID);
    }

    /// `use_snapshot(id)` pins THAT snapshot (Java `BatchScan.useSnapshot`).
    #[tokio::test]
    async fn test_batch_scan_use_snapshot_selects_that_snapshot() {
        let table = TableTestFixture::new().table;
        let snapshot = table
            .batch_scan()
            .use_snapshot(TAG_TEST_SNAPSHOT_ID)
            .snapshot()
            .unwrap()
            .expect("the pinned snapshot");
        assert_eq!(snapshot.snapshot_id(), TAG_TEST_SNAPSHOT_ID);
        assert_ne!(snapshot.snapshot_id(), CURRENT_SNAPSHOT_ID);
    }

    /// `use_ref("main")` resolves to the table default; `use_ref("test")` resolves to the tagged
    /// (older) snapshot — NOT the current one (Java `BatchScan.useRef`).
    #[tokio::test]
    async fn test_batch_scan_use_ref() {
        let table = TableTestFixture::new().table;

        let main = table
            .batch_scan()
            .use_ref("main")
            .snapshot()
            .unwrap()
            .expect("main snapshot");
        assert_eq!(main.snapshot_id(), CURRENT_SNAPSHOT_ID);

        let tagged = table
            .batch_scan()
            .use_ref("test")
            .snapshot()
            .unwrap()
            .expect("tag snapshot");
        assert_eq!(tagged.snapshot_id(), TAG_TEST_SNAPSHOT_ID);
        assert_ne!(tagged.snapshot_id(), CURRENT_SNAPSHOT_ID);
    }

    /// An unknown ref surfaces as a typed error (Java "Cannot find ref %s"), naming the ref.
    #[tokio::test]
    async fn test_batch_scan_use_ref_unknown_errors() {
        let table = TableTestFixture::new().table;
        let error = table
            .batch_scan()
            .use_ref("does_not_exist")
            .snapshot()
            .expect_err("unknown ref must error");
        assert_eq!(error.kind(), repark_iceberg_error::ErrorKind::DataInvalid);
        assert!(
            error.message().contains("does_not_exist"),
            "error should name the missing ref, got: {error}"
        );
    }

    /// `as_of_time` resolves to the greatest snapshot at or before the time, as Java
    /// `SnapshotUtil.snapshotIdAsOfTime` does. This pins all three boundary points.
    ///
    /// Mutation this catches: a `<` boundary, or picking the earliest match. Both pick snap1
    /// exactly at snap2's timestamp.
    #[tokio::test]
    async fn test_batch_scan_as_of_time_boundary_is_inclusive() {
        let table = TableTestFixture::new().table;

        // Exactly on snap2's timestamp ⇒ snap2 (the inclusive-boundary case; `<` would red this).
        let at_snap2 = table
            .batch_scan()
            .as_of_time(SNAP2_TS)
            .snapshot()
            .unwrap()
            .expect("a snapshot as of snap2's timestamp");
        assert_eq!(
            at_snap2.snapshot_id(),
            CURRENT_SNAPSHOT_ID,
            "as_of_time exactly at snap2's timestamp must select snap2 (inclusive <=)"
        );

        // 1ms before snap2 ⇒ snap1 (the greatest timestamp <= the arg is snap1).
        let just_before_snap2 = table
            .batch_scan()
            .as_of_time(SNAP2_TS - 1)
            .snapshot()
            .unwrap()
            .expect("a snapshot 1ms before snap2");
        assert_eq!(
            just_before_snap2.snapshot_id(),
            TAG_TEST_SNAPSHOT_ID,
            "as_of_time 1ms before snap2 must select snap1, not snap2"
        );

        // Exactly on snap1's timestamp ⇒ snap1 (inclusive again).
        let at_snap1 = table
            .batch_scan()
            .as_of_time(SNAP1_TS)
            .snapshot()
            .unwrap()
            .expect("a snapshot as of snap1's timestamp");
        assert_eq!(at_snap1.snapshot_id(), TAG_TEST_SNAPSHOT_ID);

        // Well after snap2 ⇒ still snap2 (the greatest <= is the latest entry).
        let after_all = table
            .batch_scan()
            .as_of_time(SNAP2_TS + 1_000_000)
            .snapshot()
            .unwrap()
            .expect("a snapshot well after snap2");
        assert_eq!(after_all.snapshot_id(), CURRENT_SNAPSHOT_ID);
    }

    /// `as_of_time` with NO log entry `<=` the timestamp errors (Java "Cannot find a snapshot older
    /// than %s"). MUTATION BAIT: a "pick the earliest snapshot regardless" bug would return snap1
    /// here instead of erroring.
    #[tokio::test]
    async fn test_batch_scan_as_of_time_before_all_errors() {
        let table = TableTestFixture::new().table;
        let before = SNAP1_TS - 1;
        let error = table
            .batch_scan()
            .as_of_time(before)
            .snapshot()
            .expect_err("a timestamp before every snapshot must error");
        assert_eq!(error.kind(), repark_iceberg_error::ErrorKind::DataInvalid);
        assert!(
            error
                .message()
                .contains("Cannot find a snapshot older than"),
            "error should be the Java 'Cannot find a snapshot older than' message, got: {error}"
        );
        assert!(
            error.message().contains(&before.to_string()),
            "error should name the timestamp, got: {error}"
        );
    }

    /// `as_of_time` then `plan_tasks` plans the SELECTED snapshot — the time-travel selector flows
    /// through the delegated pipeline, not just `snapshot()`.
    #[tokio::test]
    async fn test_batch_scan_as_of_time_plans_selected_snapshot() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        // as_of_time at snap2's timestamp == the current snapshot, which is the one the planning
        // manifest was written under ⇒ a non-empty plan equal to the default plan.
        let default_groups: Vec<CombinedScanTask> = fixture
            .table
            .batch_scan()
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let as_of_groups: Vec<CombinedScanTask> = fixture
            .table
            .batch_scan()
            .as_of_time(SNAP2_TS)
            .plan_tasks()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(
            !default_groups.is_empty(),
            "the default plan must be non-empty"
        );
        assert_eq!(
            group_multiset(&as_of_groups),
            group_multiset(&default_groups),
            "as_of_time(current ts) must plan the same snapshot as the default"
        );
    }

    /// MUTUAL EXCLUSION — two snapshot-pinning selectors conflict FIRST-WINS (Java `checkArgument`
    /// "Cannot override snapshot/ref, already set snapshot id=%s"). The conflict is latched at the
    /// SECOND selector and surfaces as a typed error at plan/snapshot time.
    #[tokio::test]
    async fn test_batch_scan_conflicting_selectors_error() {
        let table = TableTestFixture::new().table;

        // use_snapshot then use_snapshot.
        let error = table
            .batch_scan()
            .use_snapshot(CURRENT_SNAPSHOT_ID)
            .use_snapshot(TAG_TEST_SNAPSHOT_ID)
            .snapshot()
            .expect_err("two use_snapshot calls must conflict");
        assert_eq!(error.kind(), repark_iceberg_error::ErrorKind::DataInvalid);
        assert!(
            error.message().contains("Cannot override snapshot"),
            "got: {error}"
        );

        // use_snapshot then use_ref.
        let error = table
            .batch_scan()
            .use_snapshot(CURRENT_SNAPSHOT_ID)
            .use_ref("test")
            .snapshot()
            .expect_err("use_snapshot then use_ref must conflict");
        assert!(
            error.message().contains("Cannot override ref"),
            "got: {error}"
        );

        // use_snapshot then as_of_time, surfaced via the DELEGATED plan_tasks path (the stream type
        // is not Debug, so match the error out by hand rather than via expect_err).
        let result = table
            .batch_scan()
            .use_snapshot(CURRENT_SNAPSHOT_ID)
            .as_of_time(SNAP2_TS)
            .plan_tasks()
            .await;
        let error = match result {
            Ok(_) => panic!("use_snapshot then as_of_time must conflict"),
            Err(error) => error,
        };
        assert!(
            error.message().contains("Cannot override snapshot"),
            "got: {error}"
        );

        // as_of_time then use_snapshot (asOfTime pins via useSnapshot, so the SECOND conflicts).
        let error = table
            .batch_scan()
            .as_of_time(SNAP2_TS)
            .use_snapshot(TAG_TEST_SNAPSHOT_ID)
            .snapshot()
            .expect_err("as_of_time then use_snapshot must conflict");
        assert!(
            error.message().contains("Cannot override snapshot"),
            "got: {error}"
        );
    }

    /// `use_ref("main")` is the table-default no-op even AFTER another selector pinned a snapshot —
    /// it must NOT conflict (Java `useRef(MAIN)` early-returns without touching the pin). It also
    /// must NOT override the earlier pin.
    #[tokio::test]
    async fn test_batch_scan_use_ref_main_is_noop_not_conflict() {
        let table = TableTestFixture::new().table;
        let snapshot = table
            .batch_scan()
            .use_snapshot(TAG_TEST_SNAPSHOT_ID)
            .use_ref("main")
            .snapshot()
            .unwrap()
            .expect("the pinned snapshot survives a main no-op");
        assert_eq!(
            snapshot.snapshot_id(),
            TAG_TEST_SNAPSHOT_ID,
            "use_ref(main) must neither conflict nor override the earlier pin"
        );
    }

    // ===== Event listeners: a REAL scan genuinely fires a `ScanEvent` =====

    /// A `ScanEvent` listener that records every event into a shared sink.
    struct ScanEventRecorder {
        sink: Arc<std::sync::Mutex<Vec<crate::events::ScanEvent>>>,
    }

    impl crate::events::Listener<crate::events::ScanEvent> for ScanEventRecorder {
        fn notify(&self, event: &crate::events::ScanEvent) {
            self.sink.lock().unwrap().push(event.clone());
        }
    }

    /// `plan_files` over a real table must fire exactly one `ScanEvent`, carrying the snapshot
    /// id, the unbound filter, the table name and the projection schema id.
    ///
    /// Mutation this catches: a registry that is wired but never fires.
    #[tokio::test]
    async fn test_real_scan_fires_scan_event() {
        let _guard = crate::events::test_support::lock();

        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let sink = Arc::new(std::sync::Mutex::new(Vec::new()));
        crate::events::register::<crate::events::ScanEvent>(Arc::new(ScanEventRecorder {
            sink: sink.clone(),
        }));

        let predicate = Reference::new("y").greater_than(Datum::long(3));
        let scan = fixture
            .table
            .scan()
            .with_filter(predicate.clone())
            .select(["x", "y"])
            .build()
            .unwrap();
        let _tasks: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let events = sink.lock().unwrap();
        assert_eq!(events.len(), 1, "a real scan fires exactly one ScanEvent");
        let event = &events[0];
        assert_eq!(event.snapshot_id(), CURRENT_SNAPSHOT_ID);
        assert_eq!(event.table_name(), "db.table1");
        // The filter is the UNBOUND row filter (after the builder's `rewrite_not` normalization),
        // NOT the snapshot-bound predicate.
        assert_eq!(event.filter(), &predicate);
        assert_eq!(
            event.projection().schema_id(),
            fixture
                .table
                .metadata()
                .current_snapshot()
                .unwrap()
                .schema(fixture.table.metadata())
                .unwrap()
                .schema_id()
        );
    }

    /// Risk: a scan with NO filter fires an event whose filter is something other than the
    /// `AlwaysTrue` default (Java `BaseScan.filter()` defaults to `alwaysTrue`). Pins the default.
    #[tokio::test]
    async fn test_real_scan_no_filter_fires_always_true() {
        let _guard = crate::events::test_support::lock();

        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let sink = Arc::new(std::sync::Mutex::new(Vec::new()));
        crate::events::register::<crate::events::ScanEvent>(Arc::new(ScanEventRecorder {
            sink: sink.clone(),
        }));

        let scan = fixture.table.scan().build().unwrap();
        let _tasks: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let events = sink.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].filter(), &Predicate::AlwaysTrue);
    }

    /// Risk: an EMPTY (snapshotless) scan still fires a `ScanEvent`, diverging from Java
    /// `SnapshotScan.planFiles`, which returns empty BEFORE firing when there is no snapshot.
    /// Pins that a snapshotless scan fires NOTHING.
    #[tokio::test]
    async fn test_empty_scan_fires_no_event() {
        let _guard = crate::events::test_support::lock();

        let fixture = TableTestFixture::new_empty();

        let sink = Arc::new(std::sync::Mutex::new(Vec::new()));
        crate::events::register::<crate::events::ScanEvent>(Arc::new(ScanEventRecorder {
            sink: sink.clone(),
        }));

        let scan = fixture.table.scan().build().unwrap();
        let tasks: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(tasks.is_empty(), "snapshotless scan yields no tasks");

        assert!(
            sink.lock().unwrap().is_empty(),
            "a snapshotless scan must fire no ScanEvent"
        );
    }

    /// Within-file parallel expansion: a whole-file task with multiple `split_offsets` expands
    /// into one sub-task per offset when concurrency > 1 (used by `to_arrow` before concurrent
    /// read). Pins the expansion contract without requiring multi-RG parquet bytes.
    #[tokio::test]
    async fn test_within_file_parallel_expands_split_offset_tasks() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let scan = fixture
            .table
            .scan()
            .with_data_file_concurrency_limit(4)
            .with_within_file_read_parallelism(true)
            .build()
            .expect("build");

        let whole: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");
        let with_offsets: Vec<_> = whole
            .iter()
            .filter(|t| t.split_offsets.as_ref().is_some_and(|o| o.len() > 1))
            .collect();
        assert_eq!(
            with_offsets.len(),
            1,
            "fixture declares one multi-offset file"
        );
        let parent = with_offsets[0];
        let expected_subs = parent.split(128).expect("split").len();
        assert!(
            expected_subs > 1,
            "offsets-aware split must yield >1 subtask"
        );

        // Drive the same expand helper used by to_arrow.
        let expanded: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(scan.plan_files().await.expect("plan2"))
            .expect("expand")
            .try_collect()
            .await
            .expect("collect expanded");

        // Expansion adds (expected_subs - 1) tasks for the multi-offset file.
        assert_eq!(
            expanded.len(),
            whole.len() + expected_subs - 1,
            "multi-offset whole-file task must expand to {expected_subs} subtasks"
        );
        // Exact windows for the multi-offset parent (fixture offsets [0,400,800], length 1000).
        let mut windows: Vec<(u64, u64)> = expanded
            .iter()
            .filter(|t| {
                t.data_file_path == parent.data_file_path
                    && t.split_offsets.is_none()
                    && t.file_size_in_bytes == parent.file_size_in_bytes
            })
            .map(|t| (t.start, t.length))
            .collect();
        windows.sort_unstable();
        assert_eq!(
            windows,
            vec![(0, 400), (400, 400), (800, 200)],
            "offsets-aware windows for the multi-offset entry only"
        );
    }

    /// Non-ascending multi-offsets must NOT expand (fixed-size split would risk duplicate RGs).
    #[tokio::test]
    async fn test_within_file_parallel_skips_non_ascending_offsets() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        // Build a synthetic task stream by planning then mutating one entry's offsets is hard;
        // instead unit-test the gate helper + split interaction via a constructed FileScanTask.
        let base = {
            let mut tasks: Vec<FileScanTask> = fixture
                .table
                .scan()
                .build()
                .unwrap()
                .plan_files()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            tasks.pop().expect("at least one task")
        };
        let mut bad = base.clone();
        bad.split_offsets = Some(vec![0, 500, 400]); // not strictly ascending
        bad.data_file_format = DataFileFormat::Parquet;
        bad.start = 0;

        let scan = fixture
            .table
            .scan()
            .with_data_file_concurrency_limit(4)
            .build()
            .unwrap();
        let stream = Box::pin(futures::stream::iter(vec![Ok(bad.clone())])) as FileScanTaskStream;
        let expanded: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(stream)
            .expect("expand")
            .try_collect()
            .await
            .expect("collect");
        assert_eq!(expanded.len(), 1, "non-ascending must not expand");
        assert_eq!(expanded[0].start, 0);
        assert_eq!(expanded[0].length, bad.length);
    }

    /// Avro tasks never expand even with multi-offsets.
    #[tokio::test]
    async fn test_within_file_parallel_skips_non_parquet() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let mut task: FileScanTask = fixture
            .table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        task.data_file_format = DataFileFormat::Avro;
        task.split_offsets = Some(vec![0, 100, 200]);
        task.start = 0;

        let scan = fixture
            .table
            .scan()
            .with_data_file_concurrency_limit(4)
            .build()
            .unwrap();
        let stream = Box::pin(futures::stream::iter(vec![Ok(task.clone())])) as FileScanTaskStream;
        let expanded: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(stream)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(expanded.len(), 1, "Avro must not expand");
    }

    /// A single split offset must not expand. `can_expand` requires `offsets.len() > 1`,
    /// deliberately stricter than `FileScanTask::split`'s own gate.
    ///
    /// `split` ports Java, which accepts a one-element array and loses every row before that
    /// offset. This path is fork-local, so expanding here would make `to_arrow()` disagree with
    /// a whole-file read, silently, for no parallelism gain.
    #[tokio::test]
    async fn test_within_file_parallel_declines_a_single_split_offset() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let base: FileScanTask = fixture
            .table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .next()
            .expect("at least one task");

        let scan = fixture
            .table
            .scan()
            .with_data_file_concurrency_limit(4)
            .with_within_file_read_parallelism(true)
            .build()
            .unwrap();

        // Non-vacuity: the SAME task with TWO offsets DOES expand on this path, so a
        // `expand_within_file_parallel_tasks` that never expands cannot pass this test.
        let mut two = base.clone();
        two.data_file_format = DataFileFormat::Parquet;
        two.start = 0;
        two.split_offsets = Some(vec![4, base.length as i64 / 2]);
        let stream = Box::pin(futures::stream::iter(vec![Ok(two)])) as FileScanTaskStream;
        let expanded_two: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(stream)
            .expect("expand")
            .try_collect()
            .await
            .expect("collect");
        assert!(
            expanded_two.len() > 1,
            "fixture is non-discriminating: two ascending offsets must expand"
        );

        // A single HOSTILE offset (half-way into the file) must be declined, not expanded.
        let hostile_offset = (base.length / 2) as i64;
        let mut one = base.clone();
        one.data_file_format = DataFileFormat::Parquet;
        one.start = 0;
        one.split_offsets = Some(vec![hostile_offset]);
        let stream = Box::pin(futures::stream::iter(vec![Ok(one.clone())])) as FileScanTaskStream;
        let expanded_one: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(stream)
            .expect("expand")
            .try_collect()
            .await
            .expect("collect");

        assert_eq!(
            expanded_one.len(),
            1,
            "one split offset must not expand — there is no parallelism to win"
        );
        assert_eq!(
            (expanded_one[0].start, expanded_one[0].length),
            (0, one.length),
            "the declined task must pass through as the WHOLE file; the offsets-aware split would \
             have handed back ({hostile_offset}, ..), dropping every row before that byte and \
             making to_arrow() disagree with a whole-file read"
        );
    }

    /// Projecting `_pos` suppresses expand (absolute ordinals need whole-file decode).
    #[tokio::test]
    async fn test_within_file_parallel_suppressed_when_pos_projected() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let scan = fixture
            .table
            .scan()
            .select(["x", "_pos"])
            .with_data_file_concurrency_limit(4)
            .with_within_file_read_parallelism(true)
            .build()
            .expect("build with _pos");

        let whole: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let expanded: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(scan.plan_files().await.unwrap())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            expanded.len(),
            whole.len(),
            "_pos projection must suppress within-file expand"
        );
    }

    /// `plan_tasks` must suppress splitting under a `_pos` projection, as the `to_arrow` seam
    /// does.
    ///
    /// Mutation this catches: splitting unconditionally here. The reader's `_pos` guard then
    /// rejects every ranged task, so a scan `to_arrow()` serves correctly returns zero rows and
    /// two typed errors on this seam.
    #[tokio::test]
    async fn test_plan_tasks_does_not_split_when_pos_is_projected() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        // Non-vacuity: the SAME target really does split this fixture when `_pos` is absent.
        let without_pos = fixture
            .table
            .scan()
            .with_split_size(500)
            .with_split_open_file_cost(0)
            .build()
            .expect("build without _pos");
        let split_groups: Vec<CombinedScanTask> = without_pos
            .plan_tasks()
            .await
            .expect("plan_tasks")
            .try_collect()
            .await
            .expect("collect");
        let split_sub_tasks: usize = split_groups.iter().map(|g| g.files_count()).sum();
        assert!(
            split_groups
                .iter()
                .flat_map(|g| g.tasks())
                .any(|t| t.start != 0),
            "fixture is non-discriminating: without `_pos` this target must produce ranged \
             sub-tasks (got {split_sub_tasks} sub-tasks, all whole-file)"
        );

        let with_pos = fixture
            .table
            .scan()
            .select(["x", "_pos"])
            .with_split_size(500)
            .with_split_open_file_cost(0)
            .build()
            .expect("build with _pos");
        let whole: Vec<FileScanTask> = with_pos
            .plan_files()
            .await
            .expect("plan_files")
            .try_collect()
            .await
            .expect("collect plan_files");
        let groups: Vec<CombinedScanTask> = with_pos
            .plan_tasks()
            .await
            .expect("plan_tasks with _pos")
            .try_collect()
            .await
            .expect("collect");

        let tasks: Vec<&FileScanTask> = groups.iter().flat_map(|g| g.tasks()).collect();
        assert_eq!(
            tasks.len(),
            whole.len(),
            "a `_pos` scan must plan exactly the whole-file tasks `plan_files` produced"
        );
        for task in &tasks {
            assert_eq!(
                task.start, 0,
                "a `_pos` scan must never be handed a ranged task — the reader rejects it with a \
                 typed error, so splitting here is a total outage of the plan_tasks seam"
            );
        }
    }

    /// Disabled within-file parallelism leaves plan_files task count unchanged.
    #[tokio::test]
    async fn test_within_file_parallel_disabled_no_expand() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let scan = fixture
            .table
            .scan()
            .with_data_file_concurrency_limit(4)
            .with_within_file_read_parallelism(false)
            .build()
            .expect("build");

        let whole: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");
        let expanded: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(scan.plan_files().await.expect("plan2"))
            .expect("expand")
            .try_collect()
            .await
            .expect("collect expanded");
        assert_eq!(
            expanded.len(),
            whole.len(),
            "disabled expand must be a no-op"
        );
    }
    /// Concurrency=1 never expands (serial path).
    #[tokio::test]
    async fn test_within_file_parallel_concurrency_one_no_expand() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_for_planning().await;

        let scan = fixture
            .table
            .scan()
            .with_data_file_concurrency_limit(1)
            .with_within_file_read_parallelism(true)
            .build()
            .expect("build");

        let whole: Vec<FileScanTask> = scan
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("collect");
        let expanded: Vec<FileScanTask> = scan
            .expand_within_file_parallel_tasks(scan.plan_files().await.expect("plan2"))
            .expect("expand")
            .try_collect()
            .await
            .expect("collect expanded");
        assert_eq!(expanded.len(), whole.len());
    }
    /// Risk: the scan emit silently swallows a panicking listener (Java `SnapshotScan.planFiles`
    /// has NO guard — a throwing listener propagates). Pins that a panicking scan listener
    /// propagates out of `plan_files`.
    #[tokio::test]
    async fn test_scan_listener_panic_propagates() {
        let _guard = crate::events::test_support::lock();

        struct Panicker;
        impl crate::events::Listener<crate::events::ScanEvent> for Panicker {
            fn notify(&self, _event: &crate::events::ScanEvent) {
                panic!("scan listener boom");
            }
        }

        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        crate::events::register::<crate::events::ScanEvent>(Arc::new(Panicker));

        let scan = fixture.table.scan().build().unwrap();
        let result = std::panic::AssertUnwindSafe(async {
            let _ = scan.plan_files().await;
        });
        let outcome = futures::FutureExt::catch_unwind(result).await;
        assert!(
            outcome.is_err(),
            "a panicking scan listener must propagate out of plan_files (Java has no guard)"
        );
    }
}
