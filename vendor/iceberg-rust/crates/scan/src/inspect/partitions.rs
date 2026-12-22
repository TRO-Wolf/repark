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

//! The `partitions` metadata table — a per-partition rollup over the current snapshot.
//!
//! This is the first AGGREGATING inspection table. It reads the current snapshot's LIVE manifest entries
//! (data AND delete, Added/Existing — [`crate::spec::ManifestEntry::is_alive`]), groups them by partition
//! value, and emits one row per partition with the rolled-up data/position-delete/equality-delete counts,
//! the total data-file size, and the spec/commit-time of the most-recent snapshot that touched the
//! partition — mirroring Java `PartitionsTable` / `PartitionsTable.Partition.update`.
//!
//! References:
//! - <https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/PartitionsTable.java>
//!
//! ## Parity (Java `PartitionsTable`)
//!
//! 1. **Unpartitioned columns.** Java `PartitionsTable.schema()` uses `TypeUtil.select` to keep
//!    everything EXCEPT field id 1 (`partition`) AND field id 4 (`spec_id`) when the table is
//!    unpartitioned (the unpartitioned scan also omits those cells from each `StaticDataTask.Row`).
//!    This port matches that drop. The files/entries families drop only `partition` (field 102).
//!    "Unpartitioned" is Java `Partitioning.partitionType(table).fields().isEmpty()` — the unified
//!    type — so a table whose *current* spec is empty but which has historical partitioned specs
//!    keeps both columns (Java `testPartitionTypeWithSpecEvolutionInV1Tables` ends in that state).
//!
//! 2. **Multi-spec partition evolution.** The `partition` column type is
//!    [`TableMetadata::unified_partition_type`] (Java `Partitioning.partitionType`). Each file's
//!    tuple is coerced into that type via [`crate::spec::coerce_partition`] (Java
//!    `PartitionUtil.coercePartition`) before it is used as the rollup key, so two files in the
//!    same logical partition written under different specs land in one row. `append_partition`
//!    then projects the already-coerced tuple by field id (PT-0).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::builder::{
    Int32Builder, Int64Builder, StructBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Fields};
use futures::{StreamExt, stream};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::arrow::{UTC_TIME_ZONE, schema_to_arrow_schema};
use repark_iceberg_format::spec::{
    DataContentType, NestedField, PrimitiveType, Schema, Struct, StructType, Type,
    coerce_partition, select,
};
use repark_iceberg_read::arrow::partition_values::{append_partition, compare_partition_values};
use repark_iceberg_read::scan::ArrowRecordBatchStream;

use crate::table::Table;

/// The `partitions` metadata table (Java `PartitionsTable`).
pub struct PartitionsTable<'a> {
    table: &'a Table,
    /// Java `Partitioning.partitionType(table)` — stored so [`Self::schema`] stays infallible.
    unified_partition_type: StructType,
    snapshot_id: Option<i64>,
}

impl<'a> PartitionsTable<'a> {
    /// Fallible constructor: resolves the unified partition type up front.
    ///
    /// The DataFusion `IcebergMetadataTableProvider::try_new` is the public
    /// fallible seam (A5). G1/G2 (`DataInvalid`) surface there via this constructor.
    ///
    /// # Errors
    ///
    /// Propagates [`TableMetadata::unified_partition_type`](crate::spec::TableMetadata::unified_partition_type).
    pub fn try_new(table: &'a Table) -> Result<Self> {
        let unified_partition_type = table.metadata().unified_partition_type()?;
        Ok(Self {
            table,
            unified_partition_type,
            snapshot_id: None,
        })
    }

    #[allow(missing_docs)]
    pub fn try_at_snapshot(table: &'a Table, snapshot_id: i64) -> Result<Self> {
        let unified_partition_type = table.metadata().unified_partition_type()?;
        Ok(Self {
            table,
            unified_partition_type,
            snapshot_id: Some(snapshot_id),
        })
    }

    /// Create a new `partitions` table instance.
    ///
    /// Signature stays infallible (A5). On a G1/G2 table this falls back to
    /// [`TableMetadata::default_partition_type`] so `inspect().partitions().schema()`
    /// cannot panic; [`Self::try_new`] and `scan()` are the loud refuse paths.
    pub fn new(table: &'a Table) -> Self {
        match Self::try_new(table) {
            Ok(this) => this,
            Err(_) => Self {
                table,
                unified_partition_type: table.metadata().default_partition_type().clone(),
                snapshot_id: None,
            },
        }
    }

    /// Whether the unified partition type has no fields (Java
    /// `Partitioning.partitionType(table).fields().isEmpty()`).
    fn is_unpartitioned(&self) -> bool {
        self.unified_partition_type.fields().is_empty()
    }

    /// Returns the iceberg schema of the `partitions` metadata table.
    ///
    /// The 11 fields are in Java `PartitionsTable` COLUMN order with the EXACT (non-sequential) Java field
    /// ids: `partition`/1 (struct = the table's unified partition type, REQUIRED), `spec_id`/4 int,
    /// `record_count`/2 long, `file_count`/3 int, `total_data_file_size_in_bytes`/11 long,
    /// `position_delete_record_count`/5 long, `position_delete_file_count`/6 int,
    /// `equality_delete_record_count`/7 long, `equality_delete_file_count`/8 int, `last_updated_at`/9
    /// timestamptz OPTIONAL, `last_updated_snapshot_id`/10 long OPTIONAL.
    ///
    /// For an UNPARTITIONED table Java `TypeUtil.select`s only the count/timestamp columns —
    /// field ids 2, 3, 11, 5, 6, 7, 8, 9, 10 — dropping `partition`/1 and `spec_id`/4.
    pub fn schema(&self) -> Schema {
        let partition_type = self.unified_partition_type.clone();

        let fields = vec![
            Arc::new(NestedField::required(
                1,
                "partition",
                Type::Struct(partition_type),
            )),
            Arc::new(NestedField::required(
                4,
                "spec_id",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::required(
                2,
                "record_count",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                3,
                "file_count",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::required(
                11,
                "total_data_file_size_in_bytes",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                5,
                "position_delete_record_count",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                6,
                "position_delete_file_count",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::required(
                7,
                "equality_delete_record_count",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                8,
                "equality_delete_file_count",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                9,
                "last_updated_at",
                Type::Primitive(PrimitiveType::Timestamptz),
            )),
            Arc::new(NestedField::optional(
                10,
                "last_updated_snapshot_id",
                Type::Primitive(PrimitiveType::Long),
            )),
        ];

        let schema = Schema::builder()
            .with_fields(fields)
            .build()
            .expect("partitions metadata table schema is statically valid");
        if self.is_unpartitioned() {
            // Java `PartitionsTable.schema()`: TypeUtil.select of the 9 remaining field ids.
            select(&schema, &HashSet::from([2, 3, 11, 5, 6, 7, 8, 9, 10])).expect(
                "TypeUtil.select of the unpartitioned PartitionsTable columns is statically valid",
            )
        } else {
            schema
        }
    }

    /// Scans the `partitions` metadata table.
    ///
    /// Reads the current snapshot's manifest list → all manifests (data AND delete) → live entries, groups
    /// them by partition value, and rolls each group up per Java `PartitionsTable.Partition.update`:
    /// DATA files contribute record/file/size; POSITION_DELETES and EQUALITY_DELETES contribute their
    /// respective counts; and `last_updated_at`/`last_updated_snapshot_id`/`spec_id` come from the file
    /// whose committing snapshot has the most-recent commit time (`>` strictly, so the first writer wins a
    /// tie — matching Java). Rows are sorted deterministically by partition value. An empty table (no
    /// current snapshot) yields one empty batch.
    pub async fn scan(&self) -> Result<ArrowRecordBatchStream> {
        let metadata = self.table.metadata();
        let partition_type = self.unified_partition_type.clone();
        let current_schema = metadata.current_schema();

        // Aggregate the live entries by coerced partition value (Java
        // `PartitionUtil.coercePartition` into `Partitioning.partitionType`).
        let mut partitions: HashMap<Struct, Partition> = HashMap::new();
        let snapshot = match self.snapshot_id {
            Some(snapshot_id) => Some(metadata.snapshot_by_id(snapshot_id).ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("Cannot find snapshot: {snapshot_id}"),
                )
            })?),
            None => metadata.current_snapshot(),
        };
        if let Some(snapshot) = snapshot {
            let manifest_list = snapshot
                .load_manifest_list(self.table.file_io(), metadata)
                .await?;
            let schema_fallback = Some(metadata.current_schema().clone());
            for manifest_file in manifest_list.entries() {
                let manifest = manifest_file
                    .load_manifest_with_schema_fallback(
                        self.table.file_io(),
                        schema_fallback.clone(),
                    )
                    .await?;
                for entry in manifest.entries() {
                    if !entry.is_alive() {
                        continue;
                    }
                    let data_file = entry.data_file();
                    let spec = metadata
                        .partition_spec_by_id(data_file.partition_spec_id)
                        .ok_or_else(|| {
                            Error::new(
                                ErrorKind::DataInvalid,
                                format!(
                                    "data file {} was written under partition spec id {}, which is not in the table metadata",
                                    data_file.file_path(),
                                    data_file.partition_spec_id
                                ),
                            )
                        })?;
                    let key = coerce_partition(
                        &partition_type,
                        spec,
                        current_schema,
                        data_file.partition(),
                    )?;
                    let key = key.promoted_to(&partition_type).unwrap_or(key);
                    let partition = partitions
                        .entry(key.clone())
                        .or_insert_with(|| Partition::new(key));

                    // last_updated_* + spec_id are set from the most-recent-commit file (Java
                    // `Partition.update`: snapshot commit time in MICROS, strict `>` so first-writer wins).
                    if let Some(snapshot_id) = entry.snapshot_id()
                        && let Some(committing) = metadata.snapshot_by_id(snapshot_id)
                    {
                        let commit_time_micros = committing.timestamp_ms() * 1000;
                        if partition
                            .last_updated_at
                            .is_none_or(|current| commit_time_micros > current)
                        {
                            partition.spec_id = data_file.partition_spec_id;
                            partition.last_updated_at = Some(commit_time_micros);
                            partition.last_updated_snapshot_id = Some(committing.snapshot_id());
                        }
                    }

                    match data_file.content_type() {
                        DataContentType::Data => {
                            partition.data_record_count += data_file.record_count();
                            partition.data_file_count += 1;
                            partition.total_data_file_size_in_bytes +=
                                data_file.file_size_in_bytes();
                        }
                        DataContentType::PositionDeletes => {
                            partition.position_delete_record_count += data_file.record_count();
                            partition.position_delete_file_count += 1;
                        }
                        DataContentType::EqualityDeletes => {
                            partition.equality_delete_record_count += data_file.record_count();
                            partition.equality_delete_file_count += 1;
                        }
                    }
                }
            }
        }

        // Deterministic output: sort the partition rows by their partition tuple value.
        let mut rows: Vec<Partition> = partitions.into_values().collect();
        rows.sort_by(|left, right| compare_partition_values(&left.key, &right.key));

        let arrow_schema = Arc::new(schema_to_arrow_schema(&self.schema())?);
        let batch = self.build_batch(arrow_schema, &partition_type, &rows)?;
        Ok(stream::iter(vec![Ok(batch)]).boxed())
    }

    /// Builds the single output [`RecordBatch`] from the rolled-up partition rows.
    ///
    /// Unpartitioned tables omit `partition` and `spec_id` to match Java `PartitionsTable.task`
    /// (`StaticDataTask.Row.of` without those two cells).
    fn build_batch(
        &self,
        arrow_schema: Arc<arrow_schema::Schema>,
        partition_type: &StructType,
        rows: &[Partition],
    ) -> Result<RecordBatch> {
        let unpartitioned = self.is_unpartitioned();
        // Row keys are already coerced into the unified type, so `append_partition`'s
        // field-id walk is an identity map (PT-0 still runs; the source ids are the
        // unified field ids in unified order).
        let unified_field_ids: Vec<i32> = partition_type
            .fields()
            .iter()
            .map(|field| field.id)
            .collect();
        let mut partition = if unpartitioned {
            None
        } else {
            let partition_fields = partition_arrow_fields(&arrow_schema)?;
            Some(StructBuilder::from_fields(partition_fields, rows.len()))
        };
        let mut spec_id = if unpartitioned {
            None
        } else {
            Some(Int32Builder::new())
        };
        let mut record_count = Int64Builder::new();
        let mut file_count = Int32Builder::new();
        let mut total_data_file_size_in_bytes = Int64Builder::new();
        let mut position_delete_record_count = Int64Builder::new();
        let mut position_delete_file_count = Int32Builder::new();
        let mut equality_delete_record_count = Int64Builder::new();
        let mut equality_delete_file_count = Int32Builder::new();
        let mut last_updated_at = TimestampMicrosecondBuilder::new().with_timezone(UTC_TIME_ZONE);
        let mut last_updated_snapshot_id = Int64Builder::new();

        for row in rows {
            if let Some(partition) = partition.as_mut() {
                append_partition(partition, partition_type, &unified_field_ids, &row.key)?;
            }
            if let Some(spec_id) = spec_id.as_mut() {
                spec_id.append_value(row.spec_id);
            }
            record_count.append_value(row.data_record_count as i64);
            file_count.append_value(row.data_file_count);
            total_data_file_size_in_bytes.append_value(row.total_data_file_size_in_bytes as i64);
            position_delete_record_count.append_value(row.position_delete_record_count as i64);
            position_delete_file_count.append_value(row.position_delete_file_count);
            equality_delete_record_count.append_value(row.equality_delete_record_count as i64);
            equality_delete_file_count.append_value(row.equality_delete_file_count);
            last_updated_at.append_option(row.last_updated_at);
            last_updated_snapshot_id.append_option(row.last_updated_snapshot_id);
        }

        let mut columns: Vec<ArrayRef> = Vec::with_capacity(arrow_schema.fields().len());
        if let Some(mut partition) = partition {
            columns.push(Arc::new(partition.finish()));
        }
        if let Some(mut spec_id) = spec_id {
            columns.push(Arc::new(spec_id.finish()));
        }
        columns.push(Arc::new(record_count.finish()));
        columns.push(Arc::new(file_count.finish()));
        columns.push(Arc::new(total_data_file_size_in_bytes.finish()));
        columns.push(Arc::new(position_delete_record_count.finish()));
        columns.push(Arc::new(position_delete_file_count.finish()));
        columns.push(Arc::new(equality_delete_record_count.finish()));
        columns.push(Arc::new(equality_delete_file_count.finish()));
        columns.push(Arc::new(last_updated_at.finish()));
        columns.push(Arc::new(last_updated_snapshot_id.finish()));
        Ok(RecordBatch::try_new(arrow_schema, columns)?)
    }
}

/// One partition's rolled-up aggregates (Java `PartitionsTable.Partition`).
///
/// Counts use `u64` because the underlying `DataFile::{record_count, file_size_in_bytes}` are `u64`; the
/// Arrow output narrows the record/size counts to `i64` (matching Java's `long` columns).
struct Partition {
    /// The partition tuple value (the aggregation key).
    key: Struct,
    spec_id: i32,
    data_record_count: u64,
    data_file_count: i32,
    total_data_file_size_in_bytes: u64,
    position_delete_record_count: u64,
    position_delete_file_count: i32,
    equality_delete_record_count: u64,
    equality_delete_file_count: i32,
    /// Commit time (MICROS) of the most-recent snapshot that touched this partition; `None` until set.
    last_updated_at: Option<i64>,
    last_updated_snapshot_id: Option<i64>,
}

impl Partition {
    fn new(key: Struct) -> Self {
        Self {
            key,
            spec_id: 0,
            data_record_count: 0,
            data_file_count: 0,
            total_data_file_size_in_bytes: 0,
            position_delete_record_count: 0,
            position_delete_file_count: 0,
            equality_delete_record_count: 0,
            equality_delete_file_count: 0,
            last_updated_at: None,
            last_updated_snapshot_id: None,
        }
    }
}

/// Extracts the `partition` column's Arrow child [`Fields`] from the table's Arrow schema, so the
/// partition [`StructBuilder`] is built with the exact child fields (and their field-id metadata) the
/// output schema declares.
fn partition_arrow_fields(arrow_schema: &arrow_schema::Schema) -> Result<Fields> {
    let partition_field = arrow_schema.field_with_name("partition").map_err(|error| {
        Error::new(
            ErrorKind::Unexpected,
            format!("partitions metadata table is missing its `partition` column: {error}"),
        )
    })?;
    match partition_field.data_type() {
        DataType::Struct(fields) => Ok(fields.clone()),
        other => Err(Error::new(
            ErrorKind::Unexpected,
            format!("partitions metadata table `partition` column is not a struct: {other:?}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::RecordBatch;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
    use futures::TryStreamExt;
    use repark_iceberg_error::ErrorKind;
    use repark_iceberg_format::arrow::UTC_TIME_ZONE;
    use repark_iceberg_format::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, ManifestEntry,
        ManifestListWriter, ManifestStatus, ManifestWriterBuilder, PrimitiveType, Snapshot, Struct,
        Type,
    };
    use repark_iceberg_read::scan::ArrowRecordBatchStream;

    use crate::inspect::PartitionsTable;
    use crate::scan::tests::TableTestFixture;
    use crate::table::Table;

    /// A known, fixed file size used for the data files in the fixtures.
    const FILE_SIZE: u64 = 1024;

    /// Concatenates a partitions-table scan into a single batch.
    async fn scan_single_batch(stream: ArrowRecordBatchStream) -> RecordBatch {
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    /// Returns the `partition.x` (long) value of each row, paired with the row index, so a test can find a
    /// specific partition row regardless of the (sorted) row order.
    fn partition_x_values(batch: &RecordBatch) -> Vec<i64> {
        let partition = batch.column_by_name("partition").unwrap().as_struct();
        let x = partition.column(0).as_primitive::<Int64Type>();
        (0..x.len()).map(|index| x.value(index)).collect()
    }

    /// Builds a manifest output file under the fixture's metadata dir.
    fn manifest_output(fixture: &TableTestFixture) -> repark_iceberg_io::OutputFile {
        fixture
            .table
            .file_io()
            .new_output(format!(
                "{}/metadata/manifest_{}.avro",
                fixture.table_location,
                uuid::Uuid::new_v4()
            ))
            .unwrap()
    }

    /// Stitches the given manifests into the current snapshot's manifest list.
    async fn write_manifest_list(
        fixture: &TableTestFixture,
        manifests: Vec<repark_iceberg_format::spec::ManifestFile>,
    ) {
        let metadata = fixture.table.metadata();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let mut writer = ManifestListWriter::v2(
            fixture
                .table
                .file_io()
                .new_output(current_snapshot.manifest_list())
                .unwrap(),
            current_snapshot.snapshot_id(),
            current_snapshot.parent_snapshot_id(),
            current_snapshot.sequence_number(),
        );
        writer.add_manifests(manifests.into_iter()).unwrap();
        writer.close().await.unwrap();
    }

    /// Builds an `Added` data-file entry in partition `x` with the given record count, committed by the
    /// current snapshot (so it inherits the current snapshot's id/seq at read time).
    fn added_data_entry(
        fixture: &TableTestFixture,
        x: i64,
        suffix: &str,
        records: u64,
    ) -> ManifestEntry {
        ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::Data)
                    .file_path(format!("{}/{suffix}", &fixture.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(FILE_SIZE)
                    .record_count(records)
                    .partition(Struct::from_iter([Some(Literal::long(x))]))
                    .build()
                    .unwrap(),
            )
            .build()
    }

    /// Writes a single DATA manifest holding the given entries (committed by the current snapshot).
    async fn write_data_manifest(
        fixture: &TableTestFixture,
        entries: Vec<ManifestEntry>,
    ) -> repark_iceberg_format::spec::ManifestFile {
        let metadata = fixture.table.metadata();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let current_schema = current_snapshot.schema(metadata).unwrap();
        let current_partition_spec = metadata.default_partition_spec();
        let mut writer = ManifestWriterBuilder::new(
            manifest_output(fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        for entry in entries {
            writer.add_entry(entry).unwrap();
        }
        writer.write_manifest_file().await.unwrap()
    }

    #[tokio::test]
    async fn test_partitions_table_same_partition_files_are_summed_into_one_row() {
        // RISK: aggregation key — two DATA files in the SAME partition must collapse into ONE row with
        // summed record_count, file_count == 2, summed total size. A per-file (un-grouped) emission would
        // produce two rows and the wrong counts.
        let fixture = TableTestFixture::new();
        let entries = vec![
            added_data_entry(&fixture, 100, "a.parquet", 3),
            added_data_entry(&fixture, 100, "b.parquet", 5),
        ];
        let manifest = write_data_manifest(&fixture, entries).await;
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        assert_eq!(batch.num_rows(), 1);
        assert_eq!(partition_x_values(&batch), vec![100]);
        let record_count = batch
            .column_by_name("record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let file_count = batch
            .column_by_name("file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        let total_size = batch
            .column_by_name("total_data_file_size_in_bytes")
            .unwrap()
            .as_primitive::<Int64Type>();
        assert_eq!(record_count.value(0), 8);
        assert_eq!(file_count.value(0), 2);
        assert_eq!(total_size.value(0), 2 * FILE_SIZE as i64);
    }

    #[tokio::test]
    async fn test_partitions_table_multiple_partitions_one_row_each_sorted() {
        // RISK: row-per-partition + deterministic order — distinct partitions must each get one row, and
        // the rows must be sorted by partition value (300/100/200 in → 100/200/300 out).
        let fixture = TableTestFixture::new();
        let entries = vec![
            added_data_entry(&fixture, 300, "c.parquet", 1),
            added_data_entry(&fixture, 100, "a.parquet", 1),
            added_data_entry(&fixture, 200, "b.parquet", 1),
        ];
        let manifest = write_data_manifest(&fixture, entries).await;
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        assert_eq!(batch.num_rows(), 3);
        assert_eq!(partition_x_values(&batch), vec![100, 200, 300]);
        let file_count = batch
            .column_by_name("file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        for index in 0..file_count.len() {
            assert_eq!(file_count.value(index), 1);
        }
    }

    #[tokio::test]
    async fn test_partitions_table_delete_files_counted_separately_from_data() {
        // RISK: content-type switch — a position-delete and an equality-delete file in the same partition
        // as a data file must increment the pos/eq delete columns ONLY, leaving the DATA columns for that
        // partition untouched. A misrouted content branch (counting a delete as data) is the headline bug.
        let fixture = TableTestFixture::new();

        let data = added_data_entry(&fixture, 100, "a.parquet", 4);
        let pos_delete = ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::PositionDeletes)
                    .file_path(format!("{}/pos-delete.parquet", &fixture.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(FILE_SIZE)
                    .record_count(2)
                    .partition(Struct::from_iter([Some(Literal::long(100))]))
                    .build()
                    .unwrap(),
            )
            .build();
        let eq_delete = ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::EqualityDeletes)
                    .file_path(format!("{}/eq-delete.parquet", &fixture.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(FILE_SIZE)
                    .record_count(7)
                    .partition(Struct::from_iter([Some(Literal::long(100))]))
                    .build()
                    .unwrap(),
            )
            .build();

        // Data in a DATA manifest, the two delete files in a DELETE manifest.
        let data_manifest = write_data_manifest(&fixture, vec![data]).await;
        let metadata = fixture.table.metadata();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let current_schema = current_snapshot.schema(metadata).unwrap();
        let current_partition_spec = metadata.default_partition_spec();
        let mut delete_writer = ManifestWriterBuilder::new(
            manifest_output(&fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_deletes();
        delete_writer.add_entry(pos_delete).unwrap();
        delete_writer.add_entry(eq_delete).unwrap();
        let delete_manifest = delete_writer.write_manifest_file().await.unwrap();
        write_manifest_list(&fixture, vec![data_manifest, delete_manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        assert_eq!(batch.num_rows(), 1);
        assert_eq!(partition_x_values(&batch), vec![100]);
        let record_count = batch
            .column_by_name("record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let file_count = batch
            .column_by_name("file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        let pos_record = batch
            .column_by_name("position_delete_record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let pos_file = batch
            .column_by_name("position_delete_file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        let eq_record = batch
            .column_by_name("equality_delete_record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let eq_file = batch
            .column_by_name("equality_delete_file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        let total_size = batch
            .column_by_name("total_data_file_size_in_bytes")
            .unwrap()
            .as_primitive::<Int64Type>();
        // DATA columns reflect ONLY the data file.
        assert_eq!(record_count.value(0), 4);
        assert_eq!(file_count.value(0), 1);
        // `total_data_file_size_in_bytes` accumulates DATA-file sizes ONLY (Java sums fileSize only in the
        // DATA branch). Both delete files also have size FILE_SIZE; if either leaked in, this would be
        // 2*FILE_SIZE or 3*FILE_SIZE. Pinning it to exactly FILE_SIZE catches a delete-size-accumulation bug.
        assert_eq!(total_size.value(0), FILE_SIZE as i64);
        // Delete columns reflect ONLY the delete files.
        assert_eq!(pos_record.value(0), 2);
        assert_eq!(pos_file.value(0), 1);
        assert_eq!(eq_record.value(0), 7);
        assert_eq!(eq_file.value(0), 1);
    }

    #[tokio::test]
    async fn test_partitions_table_last_updated_reflects_most_recent_commit_file() {
        // RISK: the `>` comparison in `Partition.update` — last_updated_at/snapshot_id/spec_id must come
        // from the file committed by the MOST-RECENT snapshot (max commit time), NOT the oldest. The
        // fixture's PARENT snapshot (3051729675574597004 @ ts 1515100955770) is older than the CURRENT
        // snapshot (3055729675574597004 @ ts 1555100955770). Both files are in partition 100: one is an
        // EXISTING entry stamped with the PARENT's id (written via `add_existing_entry`, which preserves
        // the snapshot id) so the parent genuinely participates; the other is ADDED → committed by the
        // current snapshot. The NEWER (max-time) snapshot must win. This pins the `<`-vs-`>` direction
        // (the data-correctness bug): flipping `>` to `<` makes the OLDEST snapshot win → the assertion
        // fails. The test asserts BOTH the newer time and the newer id, and the OLDER snapshot's value is
        // explicitly NOT the answer — so a min-wins regression cannot pass.
        let fixture = TableTestFixture::new();
        let metadata = fixture.table.metadata().clone();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let parent_snapshot = current_snapshot.parent_snapshot(&metadata).unwrap();
        assert!(
            parent_snapshot.timestamp_ms() < current_snapshot.timestamp_ms(),
            "fixture invariant: the parent snapshot must commit before the current one"
        );

        // Older file: committed by the PARENT snapshot. Written via `add_existing_entry`, which PRESERVES
        // the entry's snapshot id (unlike `add_entry`, which restamps it to the manifest's snapshot).
        let older = ManifestEntry::builder()
            .status(ManifestStatus::Existing)
            .snapshot_id(parent_snapshot.snapshot_id())
            .sequence_number(parent_snapshot.sequence_number())
            .file_sequence_number(parent_snapshot.sequence_number())
            .data_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::Data)
                    .file_path(format!("{}/older.parquet", &fixture.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(FILE_SIZE)
                    .record_count(1)
                    .partition(Struct::from_iter([Some(Literal::long(100))]))
                    .build()
                    .unwrap(),
            )
            .build();
        // Newer file: ADDED → committed by the CURRENT snapshot (inherits the current id at read time).
        let newer = added_data_entry(&fixture, 100, "newer.parquet", 1);

        let current_schema = current_snapshot.schema(&metadata).unwrap();
        let current_partition_spec = metadata.default_partition_spec();
        let mut writer = ManifestWriterBuilder::new(
            manifest_output(&fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        // `add_existing_entry` keeps the parent's snapshot id; `add_entry` stamps the current id.
        writer.add_existing_entry(older).unwrap();
        writer.add_entry(newer).unwrap();
        let manifest = writer.write_manifest_file().await.unwrap();
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        assert_eq!(batch.num_rows(), 1);
        let last_updated_at = batch
            .column_by_name("last_updated_at")
            .unwrap()
            .as_primitive::<TimestampMicrosecondType>();
        let last_updated_snapshot_id = batch
            .column_by_name("last_updated_snapshot_id")
            .unwrap()
            .as_primitive::<Int64Type>();
        // The CURRENT (newer, max-time) snapshot wins.
        assert_eq!(
            last_updated_at.value(0),
            current_snapshot.timestamp_ms() * 1000
        );
        assert_eq!(
            last_updated_snapshot_id.value(0),
            current_snapshot.snapshot_id()
        );
        // And it is NOT the older snapshot (a min-wins `<` regression would report this instead).
        assert_ne!(
            last_updated_snapshot_id.value(0),
            parent_snapshot.snapshot_id()
        );
    }

    #[tokio::test]
    async fn test_partitions_table_last_updated_exact_commit_time_tie_keeps_first_seen_file() {
        // RISK: the STRICT `>` tie-break in `Partition.update`. Java updates last_updated_*/spec_id only
        // when `commitMicros > lastUpdatedAt` (strict), so on an EXACT commit-time tie the FIRST-seen file
        // keeps ownership and a later equal-time file does NOT overwrite it. A `>=` regression would let the
        // LAST equal-time file win instead — silently misattributing the partition to the wrong snapshot.
        //
        // Construction: the parent snapshot's commit time is rewritten to EQUAL the current snapshot's, so
        // the two snapshots tie. Both files live in partition 100; the PARENT's file is iterated FIRST
        // (added first to the single manifest), the CURRENT's file second. With strict `>`, the first-seen
        // (parent) wins; `>=` would report the current snapshot. This is the only test that distinguishes
        // `>` from `>=`.
        let mut fixture = TableTestFixture::new();
        let mut metadata = fixture.table.metadata().clone();
        let current_snapshot = metadata.current_snapshot().unwrap().clone();
        let parent_snapshot = current_snapshot.parent_snapshot(&metadata).unwrap();
        let tied_timestamp_ms = current_snapshot.timestamp_ms();

        // Rebuild the parent snapshot with the SAME timestamp as the current one (an exact tie), preserving
        // every other field, and splice it back into the metadata snapshot map.
        let tied_parent = Snapshot::builder()
            .with_snapshot_id(parent_snapshot.snapshot_id())
            .with_parent_snapshot_id(parent_snapshot.parent_snapshot_id())
            .with_sequence_number(parent_snapshot.sequence_number())
            .with_timestamp_ms(tied_timestamp_ms)
            .with_manifest_list(parent_snapshot.manifest_list().to_string())
            .with_summary(parent_snapshot.summary().clone())
            .build();
        let tied_parent_id = tied_parent.snapshot_id();
        // `snapshots` is a `pub(crate)` field; this in-crate test splices the tied parent back in directly
        // (the same field-level access `table_metadata_builder` uses) rather than adding a spec accessor.
        metadata
            .snapshots
            .insert(tied_parent_id, Arc::new(tied_parent));
        let mutated_metadata = Arc::new(metadata);

        // Rebuild the fixture's table over the mutated metadata (same location / file_io / identifier).
        fixture.table = Table::builder()
            .metadata(mutated_metadata.clone())
            .identifier(fixture.table.identifier().clone())
            .file_io(fixture.table.file_io().clone())
            .metadata_location(
                fixture
                    .table
                    .metadata_location()
                    .expect("fixture has a metadata location")
                    .to_string(),
            )
            .build()
            .unwrap();

        // Parent's file FIRST (committed by the now-tied parent snapshot; `add_existing_entry` preserves its
        // snapshot id). Current's file SECOND (`add_entry` stamps the current snapshot id).
        let parent_file = ManifestEntry::builder()
            .status(ManifestStatus::Existing)
            .snapshot_id(tied_parent_id)
            .sequence_number(parent_snapshot.sequence_number())
            .file_sequence_number(parent_snapshot.sequence_number())
            .data_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::Data)
                    .file_path(format!("{}/tie-parent.parquet", &fixture.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(FILE_SIZE)
                    .record_count(1)
                    .partition(Struct::from_iter([Some(Literal::long(100))]))
                    .build()
                    .unwrap(),
            )
            .build();
        let current_file = added_data_entry(&fixture, 100, "tie-current.parquet", 1);

        let current_schema = current_snapshot.schema(&mutated_metadata).unwrap();
        let current_partition_spec = mutated_metadata.default_partition_spec();
        let mut writer = ManifestWriterBuilder::new(
            manifest_output(&fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        writer.add_existing_entry(parent_file).unwrap();
        writer.add_entry(current_file).unwrap();
        let manifest = writer.write_manifest_file().await.unwrap();
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        assert_eq!(batch.num_rows(), 1);
        let last_updated_at = batch
            .column_by_name("last_updated_at")
            .unwrap()
            .as_primitive::<TimestampMicrosecondType>();
        let last_updated_snapshot_id = batch
            .column_by_name("last_updated_snapshot_id")
            .unwrap()
            .as_primitive::<Int64Type>();
        // Both snapshots tie on commit time; strict `>` keeps the FIRST-seen (parent) file's ownership.
        assert_eq!(last_updated_at.value(0), tied_timestamp_ms * 1000);
        assert_eq!(
            last_updated_snapshot_id.value(0),
            tied_parent_id,
            "on an exact commit-time tie the FIRST-seen file must win (strict `>`); a `>=` regression would \
             report the current snapshot instead"
        );
        assert_ne!(
            last_updated_snapshot_id.value(0),
            current_snapshot.snapshot_id()
        );
    }

    #[tokio::test]
    async fn test_partitions_table_partition_with_only_delete_files_present_with_zero_data() {
        // RISK: a partition that has ONLY delete files (no data file) must still emit a row, with the DATA
        // columns at 0 and the delete columns populated. Dropping such a row (e.g. only emitting on a data
        // file) would hide partitions that are pure deletes.
        let fixture = TableTestFixture::new();
        let metadata = fixture.table.metadata();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let current_schema = current_snapshot.schema(metadata).unwrap();
        let current_partition_spec = metadata.default_partition_spec();

        let pos_delete = ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::PositionDeletes)
                    .file_path(format!("{}/only-delete.parquet", &fixture.table_location))
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(FILE_SIZE)
                    .record_count(9)
                    .partition(Struct::from_iter([Some(Literal::long(100))]))
                    .build()
                    .unwrap(),
            )
            .build();
        let mut delete_writer = ManifestWriterBuilder::new(
            manifest_output(&fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_deletes();
        delete_writer.add_entry(pos_delete).unwrap();
        let delete_manifest = delete_writer.write_manifest_file().await.unwrap();
        write_manifest_list(&fixture, vec![delete_manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        // The partition row is present even though it has no data file.
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(partition_x_values(&batch), vec![100]);
        let record_count = batch
            .column_by_name("record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let file_count = batch
            .column_by_name("file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        let total_size = batch
            .column_by_name("total_data_file_size_in_bytes")
            .unwrap()
            .as_primitive::<Int64Type>();
        let pos_record = batch
            .column_by_name("position_delete_record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let pos_file = batch
            .column_by_name("position_delete_file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        // DATA columns are zero; the delete columns carry the only file.
        assert_eq!(record_count.value(0), 0);
        assert_eq!(file_count.value(0), 0);
        assert_eq!(total_size.value(0), 0);
        assert_eq!(pos_record.value(0), 9);
        assert_eq!(pos_file.value(0), 1);
    }

    #[tokio::test]
    async fn test_partitions_table_excludes_deleted_tombstones() {
        // RISK: the `is_alive()` live-entry filter — a Deleted tombstone (status==2) must NOT contribute
        // to the rollup. The partition has one Added data file and one Deleted data file (same partition);
        // only the Added file may be counted. Removing the `is_alive()` filter would count the tombstone
        // (file_count==2, record_count==3) — this pins it.
        let fixture = TableTestFixture::new();
        let metadata = fixture.table.metadata().clone();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let parent_snapshot = current_snapshot.parent_snapshot(&metadata).unwrap();
        let current_schema = current_snapshot.schema(&metadata).unwrap();
        let current_partition_spec = metadata.default_partition_spec();

        let mut writer = ManifestWriterBuilder::new(
            manifest_output(&fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        // Added (live) data file: record_count 1.
        writer
            .add_entry(added_data_entry(&fixture, 100, "live.parquet", 1))
            .unwrap();
        // Deleted tombstone in the SAME partition: record_count 2 (must be ignored).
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
                            .file_path(format!("{}/tombstone.parquet", &fixture.table_location))
                            .file_format(DataFileFormat::Parquet)
                            .file_size_in_bytes(FILE_SIZE)
                            .record_count(2)
                            .partition(Struct::from_iter([Some(Literal::long(100))]))
                            .build()
                            .unwrap(),
                    )
                    .build(),
            )
            .unwrap();
        let manifest = writer.write_manifest_file().await.unwrap();
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        assert_eq!(batch.num_rows(), 1);
        let record_count = batch
            .column_by_name("record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let file_count = batch
            .column_by_name("file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        // Only the live file is counted; the tombstone is excluded.
        assert_eq!(record_count.value(0), 1);
        assert_eq!(file_count.value(0), 1);
    }

    #[tokio::test]
    async fn test_partitions_table_empty_table_yields_zero_rows() {
        // RISK: panic / spurious row on an empty table — no current snapshot must yield zero rows.
        let fixture = TableTestFixture::new_empty();
        let batches: Vec<_> = fixture
            .table
            .inspect()
            .partitions()
            .scan()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 0);
    }

    #[test]
    fn test_partitions_table_unpartitioned_schema_drops_partition_and_spec_id() {
        // RISK: Java `PartitionsTable.schema()` TypeUtil.select omits field 1 (`partition`) AND
        // field 4 (`spec_id`) on an unpartitioned table. Partitioned tables keep both.
        let partitioned = TableTestFixture::new()
            .table
            .inspect()
            .partitions()
            .schema();
        let unpartitioned = TableTestFixture::new_unpartitioned()
            .table
            .inspect()
            .partitions()
            .schema();

        assert!(partitioned.field_by_name("partition").is_some());
        assert!(partitioned.field_by_name("spec_id").is_some());

        let names: Vec<&str> = unpartitioned
            .as_struct()
            .fields()
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        assert_eq!(names, vec![
            "record_count",
            "file_count",
            "total_data_file_size_in_bytes",
            "position_delete_record_count",
            "position_delete_file_count",
            "equality_delete_record_count",
            "equality_delete_file_count",
            "last_updated_at",
            "last_updated_snapshot_id",
        ]);
        assert!(unpartitioned.field_by_name("partition").is_none());
        assert!(unpartitioned.field_by_name("spec_id").is_none());
    }

    #[tokio::test]
    async fn test_partitions_table_unpartitioned_drops_partition_and_spec_id() {
        // RISK: Java unpartitioned `PartitionsTable.task` emits one root row without `partition`
        // or `spec_id`. The remaining aggregates still roll up both files.
        let fixture = TableTestFixture::new_unpartitioned();
        let metadata = fixture.table.metadata();
        let current_snapshot = metadata.current_snapshot().unwrap();
        let current_schema = current_snapshot.schema(metadata).unwrap();
        let current_partition_spec = metadata.default_partition_spec();

        let mut writer = ManifestWriterBuilder::new(
            manifest_output(&fixture),
            Some(current_snapshot.snapshot_id()),
            None,
            current_schema.clone(),
            current_partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        for suffix in ["u1.parquet", "u2.parquet"] {
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/{suffix}", &fixture.table_location))
                                .file_format(DataFileFormat::Parquet)
                                .file_size_in_bytes(FILE_SIZE)
                                .record_count(1)
                                .partition(Struct::empty())
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .unwrap();
        }
        let manifest = writer.write_manifest_file().await.unwrap();
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;

        // Exactly one root row aggregating both files.
        assert_eq!(batch.num_rows(), 1);
        let record_count = batch
            .column_by_name("record_count")
            .unwrap()
            .as_primitive::<Int64Type>();
        let file_count = batch
            .column_by_name("file_count")
            .unwrap()
            .as_primitive::<Int32Type>();
        assert_eq!(record_count.value(0), 2);
        assert_eq!(file_count.value(0), 2);
        assert!(
            batch.column_by_name("partition").is_none(),
            "unpartitioned partitions table must drop `partition` (Java TypeUtil.select)"
        );
        assert!(
            batch.column_by_name("spec_id").is_none(),
            "unpartitioned partitions table must drop `spec_id` (Java TypeUtil.select)"
        );
    }

    #[tokio::test]
    async fn test_partitions_table_arrow_schema_columns_types_and_field_ids() {
        // RISK: wrong column set / types / field ids — the interop contract. Assert the 11 columns in
        // Java order, the leading types (partition Struct, the counts, last_updated_at = Timestamp(µs,UTC)
        // OPTIONAL), and the EXACT non-sequential Java field ids.
        use arrow_schema::DataType;
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

        let fixture = TableTestFixture::new();
        let schema = fixture.table.inspect().partitions().schema();
        let arrow = repark_iceberg_format::arrow::schema_to_arrow_schema(&schema).unwrap();

        let names: Vec<&str> = arrow.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec![
            "partition",
            "spec_id",
            "record_count",
            "file_count",
            "total_data_file_size_in_bytes",
            "position_delete_record_count",
            "position_delete_file_count",
            "equality_delete_record_count",
            "equality_delete_file_count",
            "last_updated_at",
            "last_updated_snapshot_id",
        ]);

        // Field ids (the non-sequential Java ids).
        let field_id = |name: &str| -> &str {
            arrow
                .field_with_name(name)
                .unwrap()
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .unwrap()
                .clone()
                .leak()
        };
        assert_eq!(field_id("partition"), "1");
        assert_eq!(field_id("spec_id"), "4");
        assert_eq!(field_id("record_count"), "2");
        assert_eq!(field_id("file_count"), "3");
        assert_eq!(field_id("total_data_file_size_in_bytes"), "11");
        assert_eq!(field_id("position_delete_record_count"), "5");
        assert_eq!(field_id("position_delete_file_count"), "6");
        assert_eq!(field_id("equality_delete_record_count"), "7");
        assert_eq!(field_id("equality_delete_file_count"), "8");
        assert_eq!(field_id("last_updated_at"), "9");
        assert_eq!(field_id("last_updated_snapshot_id"), "10");

        // Types + optionality.
        assert!(matches!(
            arrow.field_with_name("partition").unwrap().data_type(),
            DataType::Struct(_)
        ));
        assert_eq!(
            arrow.field_with_name("spec_id").unwrap().data_type(),
            &DataType::Int32
        );
        assert_eq!(
            arrow.field_with_name("record_count").unwrap().data_type(),
            &DataType::Int64
        );
        assert_eq!(
            arrow.field_with_name("file_count").unwrap().data_type(),
            &DataType::Int32
        );
        let last_updated_at = arrow.field_with_name("last_updated_at").unwrap();
        assert_eq!(
            last_updated_at.data_type(),
            &DataType::Timestamp(
                arrow_schema::TimeUnit::Microsecond,
                Some(UTC_TIME_ZONE.into())
            )
        );
        assert!(last_updated_at.is_nullable());
        assert!(
            arrow
                .field_with_name("last_updated_snapshot_id")
                .unwrap()
                .is_nullable()
        );
        // The count/file columns are required.
        assert!(!arrow.field_with_name("record_count").unwrap().is_nullable());
        assert!(!arrow.field_with_name("partition").unwrap().is_nullable());
    }

    #[tokio::test]
    async fn test_partitions_table_reports_file_spec_id() {
        // RISK (decision 2 — single-spec correctness): the reported spec_id must be the FILE's own
        // partition_spec_id (here 0), not a hard-coded value — so under partition evolution each row at
        // least carries its true spec id even though cross-spec partition-type UNIFICATION is deferred.
        let fixture = TableTestFixture::new();
        let entries = vec![added_data_entry(&fixture, 100, "a.parquet", 1)];
        let manifest = write_data_manifest(&fixture, entries).await;
        write_manifest_list(&fixture, vec![manifest]).await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;
        let spec_id = batch
            .column_by_name("spec_id")
            .unwrap()
            .as_primitive::<Int32Type>();
        assert_eq!(spec_id.value(0), 0);
    }

    #[test]
    fn test_compare_partition_values_multi_field_and_null_first_ordering() {
        // RISK: the hand-rolled `compare_partition_values` comparator. The aggregating tests only exercise
        // SINGLE long partitions, so this pins the comparator's harder cases directly: (1) a leading-field
        // difference decides regardless of later fields; (2) when the first field ties, the SECOND field
        // breaks it; (3) a null first field sorts BEFORE any value (null-first); (4) a non-long primitive
        // (String) compares by value, not by enum-variant order. A miswired field loop, a flipped null
        // ordering, or a wrong string comparison would change the sorted output of the partitions table.
        use std::cmp::Ordering;

        use super::compare_partition_values;

        let two_long =
            |a: i64, b: i64| Struct::from_iter([Some(Literal::long(a)), Some(Literal::long(b))]);

        // (1) Leading field decides even though the second field would order the other way.
        assert_eq!(
            compare_partition_values(&two_long(1, 99), &two_long(2, 0)),
            Ordering::Less
        );
        // (2) Tie on the first field → the second field breaks the tie.
        assert_eq!(
            compare_partition_values(&two_long(5, 1), &two_long(5, 2)),
            Ordering::Less
        );
        assert_eq!(
            compare_partition_values(&two_long(5, 2), &two_long(5, 2)),
            Ordering::Equal
        );
        // (3) Null first field sorts before a present value (null-first).
        let null_then_long = Struct::from_iter([None, Some(Literal::long(0))]);
        assert_eq!(
            compare_partition_values(&null_then_long, &two_long(0, 0)),
            Ordering::Less
        );
        assert_eq!(
            compare_partition_values(&two_long(0, 0), &null_then_long),
            Ordering::Greater
        );
        // (4) A non-long primitive (String) compares by value (`"apple" < "banana"`).
        let one_string =
            |value: &str| Struct::from_iter([Some(Literal::string(value.to_string()))]);
        assert_eq!(
            compare_partition_values(&one_string("apple"), &one_string("banana")),
            Ordering::Less
        );
        assert_eq!(
            compare_partition_values(&one_string("banana"), &one_string("banana")),
            Ordering::Equal
        );
    }

    /// Java `Partitioning.partitionType` / `PartitionsTable.schema` after
    /// `testPartitionTypeWithSpecEvolutionInV1Tables`-shaped widening: the
    /// `partition` column is the TWO-field unified type, not the default spec's
    /// type alone.
    #[test]
    fn test_partitions_schema_uses_unified_type_under_widening_evolution() {
        let fixture = TableTestFixture::new_with_widening_spec_evolution();
        let schema = fixture.table.inspect().partitions().schema();
        let partition = schema
            .field_by_name("partition")
            .expect("partition column present");
        let Type::Struct(partition_type) = partition.field_type.as_ref() else {
            panic!("partition column must be a struct");
        };
        assert_eq!(
            partition_type.fields().len(),
            2,
            "unified type is {{x, y_bucket_8}}, not the default spec alone"
        );
        assert_eq!(partition_type.fields()[0].id, 1000);
        assert_eq!(partition_type.fields()[0].name, "x");
        assert_eq!(
            partition_type.fields()[0].field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Long)
        );
        assert_eq!(partition_type.fields()[1].id, 1001);
        assert_eq!(partition_type.fields()[1].name, "y_bucket_8");
        assert_eq!(
            partition_type.fields()[1].field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Int)
        );
        assert!(schema.field_by_name("spec_id").is_some());
    }

    /// Java `PartitionUtil.coercePartition`: a spec-0 file's 1-tuple null-fills
    /// the extra unified field; a spec-1 file carries both values. Two files
    /// that coerce to different tuples stay two rows.
    #[tokio::test]
    async fn test_partitions_scan_coerces_widening_evolution() {
        let mut fixture = TableTestFixture::new_with_widening_spec_evolution();
        fixture.setup_widening_spec_manifests().await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;
        assert_eq!(batch.num_rows(), 2);

        let partition = batch.column_by_name("partition").unwrap().as_struct();
        assert_eq!(
            partition.num_columns(),
            2,
            "unified partition has two fields"
        );
        let x = partition.column(0).as_primitive::<Int64Type>();
        let bucket = partition.column(1).as_primitive::<Int32Type>();
        // Sorted by coerced tuple: {7, null} before {7, 3} (null-first).
        assert_eq!(x.value(0), 7);
        assert!(
            partition.column(1).is_null(0),
            "spec-0 file null-fills bucket"
        );
        assert_eq!(x.value(1), 7);
        assert_eq!(bucket.value(1), 3);
        assert!(!partition.column(1).is_null(1));
    }

    /// Java `PartitionsTable` keeps `partition`/`spec_id` when the unified type
    /// is non-empty even if the *current* spec is unpartitioned
    /// (`testPartitionTypeWithSpecEvolutionInV1Tables` end state).
    #[test]
    fn test_partitions_schema_keeps_columns_when_evolved_to_unpartitioned() {
        let fixture = TableTestFixture::new_evolved_to_unpartitioned();
        let schema = fixture.table.inspect().partitions().schema();
        assert!(
            schema.field_by_name("partition").is_some(),
            "historical spec 0 keeps the partition column"
        );
        assert!(
            schema.field_by_name("spec_id").is_some(),
            "historical spec 0 keeps spec_id"
        );
        let partition = schema.field_by_name("partition").unwrap();
        let Type::Struct(partition_type) = partition.field_type.as_ref() else {
            panic!("partition column must be a struct");
        };
        assert_eq!(partition_type.fields().len(), 1);
        assert_eq!(partition_type.fields()[0].id, 1000);
    }

    #[tokio::test]
    async fn test_partitions_scan_keeps_partition_when_evolved_to_unpartitioned() {
        let mut fixture = TableTestFixture::new_evolved_to_unpartitioned();
        fixture.setup_evolved_to_unpartitioned_file().await;

        let batch =
            scan_single_batch(fixture.table.inspect().partitions().scan().await.unwrap()).await;
        assert_eq!(batch.num_rows(), 1);
        assert!(
            batch.column_by_name("partition").is_some(),
            "scan must keep partition when unified type is non-empty"
        );
        assert!(batch.column_by_name("spec_id").is_some());
        assert_eq!(partition_x_values(&batch), vec![7]);
    }

    /// `try_new` is the G2 refuse path. `new_with_two_identity_specs` is a
    /// Java-invalid unifier input (field id 1000 reused for two sources) and
    /// is used here ONLY as a refusal pin, never as a successful unifier input.
    #[test]
    fn test_partitions_try_new_refuses_conflicting_field_ids() {
        let fixture = TableTestFixture::new_with_two_identity_specs();
        let error = match PartitionsTable::try_new(&fixture.table) {
            Ok(_) => panic!("G2: conflicting field ids must refuse try_new"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(
            error.message().starts_with("Conflicting partition fields"),
            "message was: {}",
            error.message()
        );
    }
}
