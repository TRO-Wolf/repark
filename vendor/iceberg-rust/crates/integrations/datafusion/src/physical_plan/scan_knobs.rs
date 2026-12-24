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

use std::pin::Pin;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use futures::{Stream, TryStreamExt};
use iceberg::expr::Predicate;
use iceberg::scan::TableScan;
use iceberg::table::Table;

use super::conform::strip_nested_metadata_from_schema;
use crate::to_datafusion_error;

/// Iceberg-specific scan knobs registered on DataFusion [`ConfigOptions`], prefix `iceberg.`.
///
/// | Knob | Default | Meaning |
/// |---|---|---|
/// | `multi_partition_scan` | `true` | `false` forces `T = 1` without touching `target_partitions` |
/// | `data_file_concurrency` | `0` | the budget `L`; `0` derives it from `target_partitions` |
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IcebergScanOptions {
    /// `false` disables multi-partition output, whatever `target_partitions` says.
    pub multi_partition_scan: bool,
    /// Total data-file concurrency budget `L`. Zero → use `target_partitions`.
    pub data_file_concurrency: usize,
    pub row_selection_enabled: bool,
    pub read_batch_size: usize,
}

pub(crate) const DEFAULT_READ_BATCH_ROWS: usize = 4096;

impl Default for IcebergScanOptions {
    fn default() -> Self {
        Self {
            multi_partition_scan: true,
            data_file_concurrency: 0,
            row_selection_enabled: true,
            read_batch_size: 0,
        }
    }
}

impl ExtensionOptions for IcebergScanOptions {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> datafusion::common::Result<()> {
        match key {
            "multi_partition_scan" => {
                self.multi_partition_scan = value.parse().map_err(|e| {
                    DataFusionError::Configuration(format!(
                        "invalid iceberg.multi_partition_scan={value}: {e}"
                    ))
                })?;
            }
            "data_file_concurrency" => {
                self.data_file_concurrency = value.parse().map_err(|e| {
                    DataFusionError::Configuration(format!(
                        "invalid iceberg.data_file_concurrency={value}: {e}"
                    ))
                })?;
            }
            "row_selection_enabled" => {
                self.row_selection_enabled = value.parse().map_err(|e| {
                    DataFusionError::Configuration(format!(
                        "invalid iceberg.row_selection_enabled={value}: {e}"
                    ))
                })?;
            }
            "read_batch_size" => {
                self.read_batch_size = value.parse().map_err(|e| {
                    DataFusionError::Configuration(format!(
                        "invalid iceberg.read_batch_size={value}: {e}"
                    ))
                })?;
            }
            _ => {
                return Err(DataFusionError::Configuration(format!(
                    "unknown iceberg config key: {key}"
                )));
            }
        }
        Ok(())
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        vec![
            ConfigEntry {
                key: "multi_partition_scan".to_string(),
                value: Some(self.multi_partition_scan.to_string()),
                description: "When false, force T=1 multi-partition off-switch without collapsing session target_partitions",
            },
            ConfigEntry {
                key: "data_file_concurrency".to_string(),
                value: Some(self.data_file_concurrency.to_string()),
                description: "Total data-file concurrency budget L (0 = derive from target_partitions)",
            },
            ConfigEntry {
                key: "row_selection_enabled".to_string(),
                value: Some(self.row_selection_enabled.to_string()),
                description: "Parquet page-index row selection on filtered scans",
            },
            ConfigEntry {
                key: "read_batch_size".to_string(),
                value: Some(self.read_batch_size.to_string()),
                description: "Rows per batch the Iceberg reader decodes (0 = the session batch size, at most 4096 when a scan of several partitions reads columns)",
            },
        ]
    }
}

impl ConfigExtension for IcebergScanOptions {
    const PREFIX: &'static str = "iceberg";
}

/// Session-derived knobs for building an Iceberg core `TableScan` and its partition assignment.
///
/// | Symbol | Value |
/// |---|---|
/// | `T` | the output partition budget: `target_partitions`, or `1` with `multi_partition_scan` off |
/// | `L` | the data-file concurrency: `data_file_concurrency`, else `target_partitions` |
/// | `P` | the per-partition concurrency `max(1, ceil(L/N))` |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ScanKnobs {
    pub batch_size: Option<usize>,
    /// The budget `L`, for `TableScanBuilder::with_data_file_concurrency_limit`.
    pub data_file_concurrency: Option<usize>,
    /// Session target partition count (raw `T` input before off-switch).
    pub target_partitions: usize,
    /// Dedicated multi-partition off-switch (pin 13). Default true.
    pub multi_partition_scan: bool,
    pub row_selection_enabled: bool,
    pub uuid_as_string: bool,
    pub read_batch_size: usize,
}

impl Default for ScanKnobs {
    fn default() -> Self {
        Self {
            batch_size: None,
            data_file_concurrency: None,
            target_partitions: 1,
            multi_partition_scan: true,
            row_selection_enabled: true,
            uuid_as_string: false,
            read_batch_size: 0,
        }
    }
}

/// Floor the session-derived knobs. `ParquetRecordBatchReader` reads `batch_size == 0` as
/// end-of-stream, which looks like a successful empty scan, and `try_buffer_unordered(0)` hangs.
pub(crate) fn clamp_scan_knob(value: usize) -> usize {
    value.max(1)
}

pub(crate) fn scan_knobs_from_context(context: &TaskContext) -> ScanKnobs {
    let config = context.session_config();
    // DataFusion does not normalize 0, and Parquet returns an empty stream for it.
    let batch_size = clamp_scan_knob(config.batch_size());
    let target_partitions = clamp_scan_knob(config.target_partitions());

    let iceberg_opts = config
        .options()
        .extensions
        .get::<IcebergScanOptions>()
        .cloned()
        .unwrap_or_default();
    let multi_partition_scan = iceberg_opts.multi_partition_scan;
    // L falls back to target_partitions when the dedicated surface is zero.
    let data_file_concurrency = if iceberg_opts.data_file_concurrency > 0 {
        clamp_scan_knob(iceberg_opts.data_file_concurrency)
    } else {
        target_partitions
    };

    ScanKnobs {
        batch_size: Some(batch_size),
        data_file_concurrency: Some(data_file_concurrency),
        target_partitions,
        multi_partition_scan,
        row_selection_enabled: iceberg_opts.row_selection_enabled,
        uuid_as_string: false,
        read_batch_size: iceberg_opts.read_batch_size,
    }
}

pub(crate) fn read_batch_rows(
    knobs: &ScanKnobs,
    partitions: usize,
    decodes_columns: bool,
) -> Option<usize> {
    if knobs.read_batch_size > 0 {
        return Some(knobs.read_batch_size);
    }
    knobs.batch_size.map(|session| {
        if partitions > 1 && decodes_columns {
            session.min(DEFAULT_READ_BATCH_ROWS)
        } else {
            session
        }
    })
}

pub(crate) fn advertised_schema(
    schema: &ArrowSchema,
    uuid_text_schema: &ArrowSchema,
    uuid_as_string: bool,
) -> ArrowSchemaRef {
    if uuid_as_string {
        Arc::new(strip_nested_metadata_from_schema(uuid_text_schema))
    } else {
        Arc::new(strip_nested_metadata_from_schema(schema))
    }
}

/// Register default [`IcebergScanOptions`] on a session config, if absent.
pub fn ensure_iceberg_scan_options(config: &mut datafusion::prelude::SessionConfig) {
    if config
        .options()
        .extensions
        .get::<IcebergScanOptions>()
        .is_none()
    {
        config
            .options_mut()
            .extensions
            .insert(IcebergScanOptions::default());
    }
}

pub(crate) async fn get_batch_stream(
    table: Table,
    snapshot_id: Option<i64>,
    project_current_schema: bool,
    column_names: Vec<String>,
    predicates: Option<Predicate>,
    knobs: ScanKnobs,
    row_cap: Option<usize>,
) -> DFResult<Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>>> {
    let table_scan = build_table_scan(
        &table,
        snapshot_id,
        project_current_schema,
        column_names,
        predicates,
        knobs,
        row_cap,
    )?;

    let stream = table_scan
        .to_arrow()
        .await
        .map_err(to_datafusion_error)?
        .map_err(to_datafusion_error);
    Ok(Box::pin(stream))
}

pub(crate) fn build_table_scan(
    table: &Table,
    snapshot_id: Option<i64>,
    project_current_schema: bool,
    column_names: Vec<String>,
    predicates: Option<Predicate>,
    knobs: ScanKnobs,
    row_cap: Option<usize>,
) -> datafusion::error::Result<TableScan> {
    let mut scan_builder = match snapshot_id {
        Some(snapshot_id) => table.scan().snapshot_id(snapshot_id),
        None => table.scan(),
    };
    if project_current_schema {
        scan_builder = scan_builder.project_current_schema();
    }
    let mut scan_builder = scan_builder.select(column_names);
    if let Some(pred) = predicates {
        scan_builder = scan_builder.with_filter(pred);
    }
    if let Some(batch_size) = read_batch_rows(&knobs, 1, true) {
        scan_builder = scan_builder.with_batch_size(Some(clamp_scan_knob(batch_size)));
    }
    if let Some(concurrency) = knobs.data_file_concurrency {
        scan_builder = scan_builder.with_data_file_concurrency_limit(clamp_scan_knob(concurrency));
    }
    scan_builder
        .with_row_selection_enabled(knobs.row_selection_enabled)
        .with_row_cap(row_cap)
        .build()
        .map_err(to_datafusion_error)
}
