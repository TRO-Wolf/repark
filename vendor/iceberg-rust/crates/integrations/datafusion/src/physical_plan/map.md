<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# map.md — crates/integrations/datafusion/src/physical_plan/

## Purpose

Physical plans for Iceberg scans and DML. `metadata_scan.rs` is the inspect-table
exec (row R169).

## Contents

| File | Role |
|---|---|
| `scan.rs` | `IcebergTableScan` (data files; projection by field id; exact whole-table `partition_statistics` memoized at plan time as the path-deduped sum of the planned data files' manifest record counts — refused on deletes, real residuals, unknown counts, or overflow — so DataFusion folds `count(*)` without a scan). F-LIST-INSERT-1 r4: keeps the stamped `conform_schema` for field-id binding/evolution while `PlanProperties` and emitted batches carry the nested-stripped schema the provider advertises |
| `conform.rs` | F-LIST-INSERT-1 r4 size-gate split: the scanned-batch conformance block (`conform_batch` / `conform_column` — null-fill, reorder, id-matched nested evolution) plus `strip_nested_metadata_from_schema` / `strip_nested_metadata_from_record_batch` — top-level `PARQUET:field_id` kept, nested field metadata stripped so the advertised schema and the emitted batches agree |
| `scan_helpers.rs` | F-FOOTER-CACHE-1 size-gate split: the pure scan-planning helpers (`exact_table_row_count`, `resolve_bindings`, `project_bindings`) |
| `scan_knobs.rs` | F-27 size-gate split: the session scan knobs (`IcebergScanOptions`, `ScanKnobs`, `scan_knobs_from_context`, `clamp_scan_knob`, `ensure_iceberg_scan_options`), re-exported through `scan.rs` so every existing path is unchanged. `ScanKnobs.uuid_as_string` carries the provider opt-in (F-UUID-STRING-1) into `IcebergTableScan::plan`. `advertised_schema` (F-UUID-STATIC-2) is the one byte-or-text schema selector both providers call |
| `scan.rs` text rendering | F-UUID-STRING-1: with the knob on, `plan` advertises the uuid-as-text schema and `execute` renders uuid bytes to canonical text inside the scan (`conform_render_strip`), so pushdown still prunes on bytes |
| `metadata_scan.rs` | `IcebergMetadataScan` — projects inspect batches |
| `project.rs` | partition-value projection |
| `commit.rs` / `write.rs` | INSERT commit; the write exec declares and preserves hash distribution on evaluated partition values, plus partition ordering for clustered writers. `write.rs` also declares the default-sort-order input ordering (so the optimizer keeps the `SortExec`) and stamps it on every data file (row R171). `IcebergWriteExec` emits each file with its `write_partition_index` (the write task's output partition); `IcebergCommitExec` commits the collected list in ascending partition order — the `ascending_partition_order` rule `FanoutWriter::close` uses — tie-broken by that index, so v3 `first_row_id` is deterministic (F-ROWID-ORDER-1). INSERT parquet `WriterProperties` take compression from `parquet_compression_from_properties` (default zstd; table properties `write.parquet.compression-codec` / `write.parquet.compression-level`) and disable dictionary encoding unless table property `parquet.enable.dictionary` reads true (row R174). INSERT INTO commits through `merge_append` (Java `SparkWrite.BatchAppend` → `newAppend`), F-MANIFEST-MERGE-1 |
| `commit_order.rs` | session-config `DataFileCommitOrder` hook reordering the commit's data files after the ascending-partition sort; absent hook keeps today's order, non-permutation results fail the commit |
| `commit_order_tests.rs` | hook pins wired from `commit_order.rs`: no-hook ascending order, reverse hook, `ConfigOptions` visibility, unpartitioned single file, drop/duplicate refusal without a snapshot |
| `operation_id.rs` | F-INSERT-OPERATION-ID-1: the session-config `IcebergOperationId` extension (caller-supplied INSERT `engine.operation-id`), the reuse refusal (`refuse_marked_operation_id`: an `iceberg::Error` of kind `PreconditionFailed`, not retryable, no id context, `OperationIdReused` as its source; run on the plan-time table before the input executes and again on a fresh load before the commit), `commit_operation_id` (reads the id off a commit error through DataFusion wrappers) and `commit_error` (adds the id as `iceberg::Error` context). ENGINE_CONTRACT §8 |
| `commit_operation_id_tests.rs` | operation-id pins wired from `commit.rs`: lost reply (Append and Overwrite) and still-unknown errors carry the id, supplied id stamped and on the error, reuse refused (history before the input runs, landed after planning, staged) with no id on the refusal, a retryable commit error keeps its flag and the id, a failed reuse-check load carries the id and sends nothing, minted UUIDs, retryable rejection and concurrent re-base keep one stamp, SQL per-statement `TaskContext` |
| `delete.rs` / `update.rs` | DELETE / UPDATE (F-26: both MoR paths scan once for batches plus the per-path partition map via `mor_scan` and hand it to the V3 close as `known_partitions`; both return the close alongside the row count so tests pin the threading; r2: the map is DV-only and retained to touched paths). F-OUTPUT-SPEC-ID-1: both execs carry the provider-resolved `PartitionSpecRef` and the CoW/MoR-UPDATE data writers build under it |
| `file_groups.rs` | Copy-on-write DELETE and UPDATE, one DataFusion partition and one writer for each file group (`matched_rows`, `rewrite`). Small files share a writer. [Note](../../../../../../../docs/perf/iceberg-row-level-writes-2026-12-22.md) |
| `file_groups_tests.rs` | Its tests |
| `promotion.rs` | F-PROMOTE-READ-1: `widened_batch` rebuilds a scanned batch under the current table schema and widens a column written before a legal promotion (`Int32 → Int64`, `Float32 → Float64`, `Decimal128(p,s) → Decimal128(p',s)`); every other mismatch still fails in `RecordBatch::try_new`. Called from `delete.rs` (`table_column_batch`, the merge-on-read delete predicate batch) |
| `mor_scan.rs` | F-26 r2 size-gate split: the MoR scan seam (`mor_scan_stream`) plus the DV-only partition-map shaping (`dv_partitions_for`), called from `delete.rs`. F-EVO-SCAN-1: the scan projects the current schema over the pinned snapshot's files, so DML survives `ADD`/`RENAME COLUMN` with no write since |
| `delete_position_deletes.rs` | F-26 size-gate split: the V2 position-delete writers (`write_position_deletes`, grouping, per-partition write) in the resolved delete format (`write.delete.format.default`, else the table data format; WO-PR5a), called from `delete.rs`; honours `write.delete.granularity` (Spark default `file`: one file per data file; `partition`: one per partition; unknown refuses before IO), F-DELETE-GRANULARITY-1. F-POSDEL-BATCH-1: the per-partition write cuts the sorted pairs with `chunk_position_delete_pairs`, builds one `RecordBatch` per chunk (`position_delete_chunk_batch`), calls `write` per chunk and `close` once. A chunk holds at most `write.delete.position-delete-batch-rows` rows (default 1,048,576; below 1 or non-numeric refuses with a Plan error) and at most `POSITION_DELETE_BATCH_BYTE_BOUND` (256 MiB) path bytes. A chunk past `i32::MAX` path bytes returns `DataFusionError::Internal` instead of panicking. Four pins past `i32::MAX` are `#[ignore]`d and run on demand: `writer_loop_chunks_partition_past_i32_max` (the production write path over 3000 × 800 KiB paths, read back in input order), `chunk_batch_refuses_path_bytes_past_i32_max` (the guard branch, one path of 2,200,000,000 bytes), `chunk_batch_one_chunk_past_i32_max_returns_internal` (the whole slice as one chunk) and `stress_chunked_batches_cover_partition_past_i32_max` (the cut at the default bounds) |
| `delete_decode.rs` | F-OUTPUT-SPEC-ID-1 size-gate split: the reserved `_file` / `_pos` column decoders (`decode_file_path`, `decode_file_paths_batch`, `decode_position`), called from `delete.rs` |
| `delete_tests.rs` | F-26 size-gate split: the `delete.rs` unit tests plus the MoR `known_partitions` pins, control and measure |
| `delete_legacy_merge.rs` | F-22: thin wrapper; close collects legacy deletes in one pass and merges via `load_legacy_positions_by_path` (R114). F-26: this wrapper takes the caller-supplied `known_partitions` map; the MoR DELETE/UPDATE plans carry it from their own scan tasks (`to_arrow_with_file_partitions`), so the F-23 skip fires in tree with no new walk (`live_data_file_partitions` untouched) |
| `repartition.rs` / `sort.rs` | writer helpers; every partitioned spec hashes the projected `_partition` struct, while unpartitioned input stays round-robin. `sort.rs` additionally resolves the default sort order into a per-partition `SortExec` plus the `sort_order_id` stamp (`sort_for_write` / `write_sort_plan`; row R171). Float/double keys sort through a NaN-canonicalising wrapper, and the leading `_partition` key canonicalises NaN only, so `-0.0` and `0.0` partitions sort apart (ZERO-PARTITION-MERGE-1); nested struct-child keys resolve by field id (`NestedFieldExpr` with null-parent propagation); unresolvable orders keep the unsorted plan with a 0 stamp; fanout-off without a `_partition` column keeps the input as-is |
| `expr_to_predicate.rs` | filter pushdown (F-ICE-NAN-PUSHDOWN-1: NaN equality and IN rewrite to `is_nan`, never a NaN literal; ranges and NOT IN with NaN stay unpushed; F-LIST-NULL-ACCESSOR-1: `term_binds_soundly` mirrors `Reference::bind` — field plus accessor — so null tests and every other operator on list/map/struct or accessorless leaf names drop to residual evaluation instead of raising `Accessor for Field … not found`; F-UUID-STRING-1: `FixedSizeBinary(16)` literals convert to uuid datums, which is what the provider's uuid-text filter rewrite emits; with the option off this is a pure pruning gain — a byte literal on a uuid column now plans 1 of 2 files where it planned 2, rows unchanged, pinned by `uuid_option_off_byte_literal_prunes_with_unchanged_rows`) |
| `expr_to_predicate_nan_tests.rs` | conversion unit pins for the NaN arms, wired via `#[path]` from `expr_to_predicate.rs` |
| `write_tests.rs` | WO-R20 size-gate split: the whole `write.rs` `mod tests` (INSERT exec, metrics-default, ORC/Avro/Puffin/bogus format pins, parquet dictionary policy), wired via `#[path]` from `write.rs` |
| `list_null_tests.rs` | F-LIST-NULL-ACCESSOR-1 e2e cells: `IS NULL` / `IS NOT NULL` DELETE/UPDATE/SELECT over `list<int>`, `list<struct<a:int>>`, `map<string,int>` and `struct<a:int>` on v2/v3 × CoW/MoR, exact surviving ids vs the run-23a list-null oracle |
| `dangling_dv_delete_tests.rs` | F-DANGLING-DV-COMMIT-1 e2e cell: a v3 CoW DELETE that removes a whole DV-bearing data file drops the DV in the commit (`removed-dvs`/`removed-delete-files` summary counters), live ids unchanged |
| `row_lineage.rs` / `snapshot_target.rs` / `cow_affected.rs` | DML helpers. `row_lineage.rs` is the single lineage attach path for COW DELETE/UPDATE and MoR UPDATE (`attach_update_lineage`, `cow_scan`); `cow_scan` projects the current schema over the pinned snapshot's files (F-EVO-SCAN-1). Its `StreamingDataFileWriter` takes compression from `parquet_compression_from_properties` (F-WRITE-COMPRESS-2) |
| `mod.rs` | module root |

## I want to...

| I want to... | go to |
|---|---|
| Honor metadata-table `projection` | `metadata_scan.rs` (schema at plan time, `RecordBatch::project` at execute) |
| Honor data-table `projection` | `scan.rs` `IcebergTableScan::new` |
| Change INSERT / DELETE / UPDATE | `commit.rs` / `delete.rs` / `update.rs` |
| Change how many files a copy-on-write rewrite writes | `file_groups.rs` |
| Supply or read an INSERT's `engine.operation-id` | `operation_id.rs` (`IcebergOperationId`, `commit_operation_id`), threaded in `commit.rs` `execute` |
| Merge V2 parquet position deletes into a V3 DV | `delete_legacy_merge.rs` `write_deletion_vectors` → `close_touched_dv_containers_with_partitions` (`legacy_deletes` + `load_legacy_positions_by_path`) |
| Carry V3 `_row_id` on MoR UPDATE | `delete.rs` `merge_on_read_update` + `row_lineage.rs` |

## Pointers

- **Up:** [../map.md](../map.md) · **Related:** [../table/map.md](../table/map.md)

## Debug

### Known failure modes

| Symptom | Likely cause |
|---|---|
| Metadata plan schema has every column | `IcebergMetadataScan::new` ignored `projection` |
| A commit error has no operation id (`commit_operation_id` returns `None`) | a commit path in `commit.rs` maps with `to_datafusion_error` instead of `commit_error` |
| Empty projection panics or reports 0 rows | `RecordBatch::project(&[])` must keep `num_rows` |
| Reordered columns come back in table order | execute path is not applying `batch.project(indices)` |
| MoR UPDATE reassigns `_row_id` | `merge_on_read_update` omitted `push_lineage_scan_columns` / `attach_update_lineage` |
| COW rewrite drifts `next-row-id` | layout mismatch (file / manifest count between the compared trees); an unassigned V3 DATA manifest advances by existing+added rows, a carried assigned manifest advances 0 (`spec/manifest/map.md`) |
| V3 MoR DELETE on a diverged branch: data file is not a live file of the scanned snapshot | `close_touched_dv_containers` walked `current_snapshot()` (main). Pass the scan snapshot to `close_touched_dv_containers_at` |
| V3 DELETE on a V2-upgrade table with live parquet position deletes resurrects rows | close must return `legacy_deletes` from the same delete-manifest pass and merge via `load_legacy_positions_by_path`; file-scoped parquet is removed, partition-scoped is kept |
| Delete manifests are read twice per V3 DELETE | F-22: `write_deletion_vectors` must not walk manifests; consume `DvContainerClose::legacy_deletes` |
| Pure-DV close rereads every data manifest | F-23: skip the walk when `pending_legacy` is empty and `known_partitions` covers every touched path. F-26: the MoR DELETE/UPDATE plans supply that map from their scan tasks, so the skip fires in tree; a partial map still walks only the missed paths |
| Partition-scoped parquet delete is dropped after a one-file DELETE | `referenced_data_file_location` is None: merge per touched file, do not add the parquet to `DvContainerClose::removed` |
| Old parquet delete from an earlier snapshot is merged into a newer data file's DV | sequence filter: skip when `delete_seq < data_seq` |
| Partitioned INSERT creates one file per source task for every partition value | `IcebergWriteExec` lost its hash requirement during `EnforceDistribution`; keep distribution and clustered ordering requirements across `with_new_children` |
| Changing `write.distribution-mode` has no effect on DataFusion INSERT | The append path does not interpret the `none`, `hash`, or `range` property values; partitioned input uses evaluated-partition hash distribution and unpartitioned input uses round-robin. Property-controlled distribution semantics remain unsupported |
| `offset overflow` panic while a DELETE writes position deletes (before F-POSDEL-BATCH-1) | `write_position_deletes_for_partition` held every deleted row's data-file path in one `StringArray` per partition; past `i32::MAX` path bytes the Arrow offsets overflowed. Now the writer cuts bounded chunks (`chunk_position_delete_pairs`, 256 MiB path bytes), and `position_delete_chunk_batch` returns `DataFusionError::Internal` naming the rows and bytes if a chunk still exceeds the limit |

### First checks

1. `IcebergMetadataScan` stores `projection` and builds `PlanProperties` from the projected schema.
2. `execute` maps each batch through `RecordBatch::project`.

### Escalate to

[docs/parity/GAP_MATRIX.md](../../../../../docs/parity/GAP_MATRIX.md) row R169
