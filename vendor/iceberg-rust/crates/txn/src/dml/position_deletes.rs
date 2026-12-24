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
use std::str::FromStr;

use repark_iceberg_format::spec::{
    DataFile, DataFileFormat, MetricsConfig, PartitionKey, Struct, TableProperties,
};
use repark_iceberg_read::arrow::FieldMatchMode;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::dml::{
    DmlError, POSITION_DELETE_BATCH_BYTE_BOUND, chunk_position_delete_pairs,
    group_pairs_by_partition, position_delete_batch_rows, position_delete_chunk_batch,
    position_delete_unpartitioned_fast_path, sort_position_delete_pairs, split_pairs_by_file,
};
use repark_iceberg_write::writer::base_writer::position_delete_writer::{
    PositionDeleteFileWriterBuilder, PositionDeleteWriterConfig,
    position_delete_writer_properties_for,
};
use repark_iceberg_write::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, TableLocationGenerator,
};
use repark_iceberg_write::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use repark_iceberg_write::writer::file_writer::{AnyFileWriterBuilder, ParquetWriterBuilder};
use repark_iceberg_write::writer::{IcebergWriter, IcebergWriterBuilder};

use super::live_data_file_partitions;

/// rolling writer produced; dropping one silently resurrects its rows. Each file is stamped with the
/// `(spec_id, partition)` of the DATA file it deletes from, which the partitioned path reads from
/// the snapshot's manifests. The commit validates that stamp against the spec.
///
/// This predicate decides which table shape may skip that walk (BUG-001, C1-L-002):
///
/// | Table shape | Path |
/// |---|---|
/// | one spec, zero fields | fast path: one file, stamped through `with_partition_spec` so the real spec id survives |
/// | multi-spec, empty default (after `DROP PARTITION FIELD`) | walk: old data files keep their own partition, and a fabricated `None`/spec-0 stamp misses on read and resurrects rows |
/// | one all-Void spec (unpartitioned, non-empty fields) | walk: it needs a null tuple of matching arity |
/// | partitioned | walk |
pub async fn write_position_deletes(
    table: &Table,
    pairs: &[(String, i64)],
    scan_snapshot_id: Option<i64>,
) -> Result<Vec<DataFile>, DmlError> {
    let granularity = delete_granularity(table)?;
    let config = PositionDeleteWriterConfig::new().map_err(DmlError::Iceberg)?;
    let metadata = table.metadata();
    let default_spec = metadata.default_partition_spec();
    let schema = metadata.current_schema();

    // Only a never-evolved empty spec skips the manifest walk — see the fast-path table above.
    if position_delete_unpartitioned_fast_path(
        metadata.partition_specs_iter().len(),
        default_spec.fields().len(),
    ) {
        match granularity {
            DeleteGranularity::Partition => {
                return write_position_deletes_for_partition(
                    table,
                    &config,
                    pairs,
                    None,
                    Some(default_spec.as_ref().clone()),
                )
                .await;
            }
            DeleteGranularity::File => {
                let mut all_delete_files: Vec<DataFile> = Vec::new();
                for run in split_pairs_by_file(pairs) {
                    let files = write_position_deletes_for_partition(
                        table,
                        &config,
                        &run,
                        None,
                        Some(default_spec.as_ref().clone()),
                    )
                    .await?;
                    all_delete_files.extend(files);
                }
                return Ok(all_delete_files);
            }
        }
    }

    let path_to_partition = live_data_file_partitions(table, scan_snapshot_id, None).await?;

    let path_to_partition: HashMap<String, (i32, Struct)> = path_to_partition
        .into_iter()
        .map(|(path, (spec_id, partition, _))| (path, (spec_id, partition)))
        .collect();
    let groups = group_pairs_by_partition(pairs, &path_to_partition)?;

    let mut ordered = Vec::from_iter(groups);
    ordered.sort_by(|left, right| {
        left.0.0.cmp(&right.0.0).then_with(|| {
            repark_iceberg_write::writer::partitioning::fanout_writer::ascending_partition_order(
                &left.0.1, &right.0.1,
            )
        })
    });

    let mut all_delete_files: Vec<DataFile> = Vec::new();
    for ((spec_id, partition), mut group_pairs) in ordered {
        // Maintain the per-file (path, pos) sort order within each group.
        sort_position_delete_pairs(&mut group_pairs);

        let spec = metadata
            .partition_spec_by_id(spec_id)
            .ok_or_else(|| {
                DmlError::Invariant(format!(
                    "position-delete: data file references unknown partition spec {spec_id}"
                ))
            })?
            .as_ref()
            .clone();
        // Carry the data file's own (spec, partition), including empty and all-Void null tuples. A
        // `None` key would fabricate spec id 0 and under-attach after DROP PARTITION FIELD.
        let partition_key =
            PartitionKey::new(spec, schema.clone(), partition).map_err(DmlError::Iceberg)?;

        match granularity {
            DeleteGranularity::Partition => {
                let files = write_position_deletes_for_partition(
                    table,
                    &config,
                    &group_pairs,
                    Some(partition_key),
                    None,
                )
                .await?;
                all_delete_files.extend(files);
            }
            DeleteGranularity::File => {
                for run in split_pairs_by_file(&group_pairs) {
                    let files = write_position_deletes_for_partition(
                        table,
                        &config,
                        &run,
                        Some(partition_key.clone()),
                        None,
                    )
                    .await?;
                    all_delete_files.extend(files);
                }
            }
        }
    }

    Ok(all_delete_files)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeleteGranularity {
    File,
    Partition,
}

fn delete_granularity(table: &Table) -> Result<DeleteGranularity, DmlError> {
    match table
        .metadata()
        .properties()
        .get(TableProperties::PROPERTY_DELETE_GRANULARITY)
    {
        None => Ok(DeleteGranularity::File),
        Some(value) if value.eq_ignore_ascii_case("file") => Ok(DeleteGranularity::File),
        Some(value) if value.eq_ignore_ascii_case("partition") => Ok(DeleteGranularity::Partition),
        Some(value) => Err(DmlError::InvalidProperty(format!(
            "Invalid value '{value}' for table property '{}'",
            TableProperties::PROPERTY_DELETE_GRANULARITY
        ))),
    }
}

/// Writes one position-delete file for a SINGLE `(spec_id, partition)` group. `pairs` must already
/// be sorted by `(path, pos)`. With `partition_key = None`, `configured_spec` MUST be `Some`, or the
/// writer fabricates `DEFAULT_PARTITION_SPEC_ID` (0) instead of the real spec id.
async fn write_position_deletes_for_partition(
    table: &Table,
    config: &PositionDeleteWriterConfig,
    pairs: &[(String, i64)],
    partition_key: Option<PartitionKey>,
    configured_spec: Option<repark_iceberg_format::spec::PartitionSpec>,
) -> Result<Vec<DataFile>, DmlError> {
    let location_gen = TableLocationGenerator::new(table.metadata()).map_err(DmlError::Iceberg)?;
    let table_props = table
        .metadata()
        .table_properties()
        .map_err(DmlError::Iceberg)?;
    let delete_format = DataFileFormat::from_str(
        table
            .metadata()
            .properties()
            .get(TableProperties::PROPERTY_DELETE_DEFAULT_FILE_FORMAT)
            .map_or(table_props.write_format_default.as_str(), String::as_str),
    )
    .map_err(DmlError::Iceberg)?;
    let file_name_gen = DefaultFileNameGenerator::new(
        "pos-del".to_string(),
        Some(uuid::Uuid::now_v7().to_string()),
        delete_format,
    );
    let metrics_config =
        MetricsConfig::for_position_delete_table(table.metadata()).map_err(DmlError::Iceberg)?;
    let file_writer_builder = match delete_format {
        DataFileFormat::Parquet => AnyFileWriterBuilder::Parquet(Box::new(
            ParquetWriterBuilder::new(
                position_delete_writer_properties_for(table.metadata().properties())
                    .map_err(DmlError::Iceberg)?,
                config.schema().clone(),
            )
            .with_metrics_config(metrics_config),
        )),
        other => AnyFileWriterBuilder::for_format(
            other,
            config.schema().clone(),
            table.metadata().properties(),
            metrics_config,
            FieldMatchMode::Name,
        )
        .map_err(DmlError::Iceberg)?,
    };
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        file_writer_builder,
        table.file_io().clone(),
        location_gen,
        file_name_gen,
    );
    if partition_key.is_none() && configured_spec.is_none() {
        return Err(DmlError::Invariant(
            "position-delete: write_position_deletes_for_partition requires either a PartitionKey \
             or a configured_spec; both None would fabricate partition_spec_id 0"
                .to_string(),
        ));
    }
    let mut builder = PositionDeleteFileWriterBuilder::new(rolling, config.clone());
    if let Some(spec) = configured_spec {
        builder = builder.with_partition_spec(spec);
    }
    let mut writer = builder
        .build(partition_key)
        .await
        .map_err(DmlError::Iceberg)?;

    let batch_rows = position_delete_batch_rows(table.metadata().properties())?;
    let chunks = chunk_position_delete_pairs(pairs, batch_rows, POSITION_DELETE_BATCH_BYTE_BOUND);
    for range in chunks {
        let batch = position_delete_chunk_batch(config, &pairs[range])?;
        writer.write(batch).await.map_err(DmlError::Iceberg)?;
    }
    let files = writer.close().await.map_err(DmlError::Iceberg)?;
    // A non-empty group MUST produce a file, or the deletes vanish and the rows come back.
    if files.is_empty() {
        return Err(DmlError::Invariant(
            "position-delete writer produced no file for a non-empty pair group".to_string(),
        ));
    }
    Ok(files)
}

#[cfg(test)]
#[path = "position_deletes_tests.rs"]
mod tests;
