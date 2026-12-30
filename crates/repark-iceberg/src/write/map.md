# map — repark-iceberg/src/write

## Layout

Thin Spark-semantics write adapter over the owned iceberg-rust fork. The heavy
table-format machinery (actions, position-delete writers, `UpdateSchema`, snapshot
management) lives in the fork; this tree translates Spark write semantics onto the
fork's native actions plus an OCC retry loop. One row per area; every leaf and
submap links its files. The pre-condensation record is
[history copy](../../../../docs/history/map-ratchet-1/crates-repark-iceberg-src-write-map-2026-11-20.md).

| area | files | charter |
|---|---|---|
| manifest | [mod.rs](mod.rs), [testing_support.rs](testing_support.rs) | module manifest; test-only support |
| append | [append.rs](append.rs), [append_fanout_serial.rs](append_fanout_serial.rs), [staged_publish.rs](staged_publish.rs), [overwrite_commit.rs](overwrite_commit.rs), [hadoop_stale_commit.rs](hadoop_stale_commit.rs), [commit_error.rs](commit_error.rs), [commit_target.rs](commit_target.rs) | bulk append, staged publish, commit targets and errors |
| overwrite | [overwrite.rs](overwrite.rs), [overwrite_filter/map.md](overwrite_filter/map.md), [overwrite_filter.rs](overwrite_filter.rs), [overwrite_scope.rs](overwrite_scope.rs), [partition_overwrite.rs](partition_overwrite.rs), [partitioned_files.rs](partitioned_files.rs), [partition_write.rs](partition_write.rs) | full-table and partition overwrites, scopes |
| predicate | [predicate_dml/map.md](predicate_dml/map.md), [predicate_dml.rs](predicate_dml.rs), [conflict_filter.rs](conflict_filter.rs), [position_delete.rs](position_delete.rs), [position_delete_batch.rs](position_delete_batch.rs), [file_scoped_rewrite.rs](file_scoped_rewrite.rs), [outer_capture.rs](outer_capture.rs), [qualifier_capture.rs](qualifier_capture.rs) | DELETE/UPDATE (target loaded through `load_written`), conflict filters, branch-aware position deletes |
| merge | [merge/map.md](merge/map.md) | MERGE INTO semantics |
| row-level | [row_level.rs](row_level.rs), [row_level_tests.rs](row_level_tests.rs), [row_level_writer_tests.rs](row_level_writer_tests.rs), [row_level_failure_tests.rs](row_level_failure_tests.rs), [faulty_storage_tests.rs](faulty_storage_tests.rs), [partition_write.rs](partition_write.rs), [statement_files.rs](statement_files.rs) | parallel writers of DELETE, UPDATE and MERGE; what a failed statement leaves |
| statement | [statement_writes/map.md](statement_writes/map.md), [statement_writes.rs](statement_writes.rs), [insert_gate.rs](insert_gate.rs), [insert_defaults/map.md](insert_defaults/map.md), [insert_defaults.rs](insert_defaults.rs), [sql_text.rs](sql_text.rs), [static_value.rs](static_value.rs) | statement writes, INSERT gate, defaults |
| conform | [conform.rs](conform.rs), [conform_stage/map.md](conform_stage/map.md), [conform_stage.rs](conform_stage.rs), [store_assign.rs](store_assign.rs), [store_cast.rs](store_cast.rs), [store_fold.rs](store_fold.rs), [store_overflow/map.md](store_overflow/map.md), [store_overflow.rs](store_overflow.rs), [negated_null_store.rs](negated_null_store.rs), [void_store.rs](void_store.rs), [ntz_store.rs](ntz_store.rs) | schema conform, store assignment, casts, overflow |
| evolution | [schema_evolution/map.md](schema_evolution/map.md), [schema_evolution.rs](schema_evolution.rs), [struct_pairing/map.md](struct_pairing/map.md), [struct_pairing.rs](struct_pairing.rs), [nested_column.rs](nested_column.rs), [nested_type_sql.rs](nested_type_sql.rs), [nested_ns_gate/map.md](nested_ns_gate/map.md), [nested_ns_gate.rs](nested_ns_gate.rs), [name_resolution.rs](name_resolution.rs), [map_key_change.rs](map_key_change.rs), [column_move.rs](column_move.rs) | schema evolution, struct pairing, nested writes |
| partition | [partition_spec/map.md](partition_spec/map.md), [partition_spec.rs](partition_spec.rs), [distribution/map.md](distribution/map.md), [distribution.rs](distribution.rs), [fanout_order.rs](fanout_order.rs), [fanout_order_tests.rs](fanout_order_tests.rs), [file_order.rs](file_order.rs), [writer_partitioning.rs](writer_partitioning.rs), [output_spec.rs](output_spec.rs) | partition specs, hash distribution, file order |
| offsets | [sink_offsets/map.md](sink_offsets/map.md), [sink_offsets.rs](sink_offsets.rs), [sink_offsets_append_fence_tests.rs](sink_offsets_append_fence_tests.rs), [sink_offsets_epoch_tests.rs](sink_offsets_epoch_tests.rs), [sink_offsets_fence_tests.rs](sink_offsets_fence_tests.rs), [sink_offsets_isolation_tests.rs](sink_offsets_isolation_tests.rs), [sink_offsets_probe_tests.rs](sink_offsets_probe_tests.rs), [sink_offsets_scope_tests.rs](sink_offsets_scope_tests.rs), [sink_offsets_tests.rs](sink_offsets_tests.rs), [sink_offsets_walk_tests.rs](sink_offsets_walk_tests.rs) | micro-batch sink offsets and fences |
| admin | [meta_delete/map.md](meta_delete/map.md), [meta_delete.rs](meta_delete.rs), [snapshot_refs.rs](snapshot_refs.rs), [table_admin.rs](table_admin.rs), [set_location.rs](set_location.rs), [truncate.rs](truncate.rs), [alter.rs](alter.rs), [session_write_conf.rs](session_write_conf.rs), [write_options.rs](write_options.rs), [writer_props.rs](writer_props.rs), [writer_plan.rs](writer_plan.rs), [scan_concurrency.rs](scan_concurrency.rs), [scan_prune.rs](scan_prune.rs) | table admin, refs, ALTER, session confs, scans; `scan_prune.rs` holds `known_source_bounds_predicate`, the target-scan predicate from a MERGE source's integer key bounds |
| misc | [data_format.rs](data_format.rs), [format_version.rs](format_version.rs), [idents.rs](idents.rs), [illegal_argument.rs](illegal_argument.rs), [unsupported.rs](unsupported.rs), [unsupported_tests.rs](unsupported_tests.rs), [encryption.rs](encryption.rs), [encryption_tests.rs](encryption_tests.rs), [sort_order.rs](sort_order.rs), [summary_collision.rs](summary_collision.rs), [update_cast.rs](update_cast.rs), [concurrency.rs](concurrency.rs), [resource_bound.rs](resource_bound.rs) | formats, refusals, encryption, sort, bounds (`update_cast.rs`: `unnamed_update_message` pairs any non-assignable `UPDATE` leaf where `store_type_name(..., true)` cannot name either side (skipping pairs where both leaves are already named, such as `ARRAY<STRING>` into `ARRAY<TIMESTAMP>`, to preserve WRITE-SPINE-1 door recording), naming `Duration`/`Interval(DayTime)` as `INTERVAL DAY TO SECOND`, `Interval(YearMonth)` as `INTERVAL YEAR TO MONTH`, `Interval(MonthDayNano)` as `INTERVAL`, `Time32`/`Time64` as `TIME(6)`, `List`/`Map`/`Struct` via `spark_leaf_type_name`, and other Arrow types via `without_field_metadata`, while allowing `TIME` into `STRING` or `TIME`; existing helpers stay non-strict so `INSERT`, `VALUES`, `MERGE`, and ANSI `UPDATE` callers are unchanged, STORE-STRING-ASSIGN-1 `UPDATE` round 3) |

Rules for new files: a new leaf joins the row of its area; a new area is a new row
with its submap.

## Purpose

`DELETE`/`UPDATE`/`INSERT` need no adapter: DataFusion plans them onto the fork's
`iceberg-datafusion` `TableProvider`. Plain `INSERT`'s store gate is an
`AnalyzerRule` ([insert_gate.rs](insert_gate.rs)), one stage before the cast, where
the pre-cast source type is still in the plan. Error boundary: this tree
re-exports `repark_common::{Error, Result}` for MERGE/append; the fold lives in
repark-core's error map.

STRING-CAST-SILENT-1, the store slice (seat S3, 2026-12-01): a text source into a `FLOAT` or
`DOUBLE` column refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` at analysis on the
append doors (`INSERT INTO … SELECT`, `insertInto`, `writeTo().append()`, `saveAsTable` append),
in both ANSI modes, through the same matrix call. The Spark door's `spark_float_stringify` turns
that conform cast into its Java parse before `InsertStoreAssignment` runs, so the pair is judged
by `InsertTextStore` ([insert_gate.rs](insert_gate.rs)), which the Spark door seats ahead of its
pre-coercion rewrites. It refuses only a source Spark also types `STRING`: a text table column,
a text literal, a `CAST(… AS STRING)`, `||` or a listed string function, through projections,
aliases, filters, sorts, joins, `GROUP BY` keys, views and `UNION` arms that are all text. The
all-text slice (2026-12-02) adds, at any nesting, a source whose every branch is such a text or
a bare `NULL`: `CASE`, `coalesce`, `nvl`, `ifnull`, `nvl2`, `IF`, `min`/`max`, a value window
(`first_value`, `last_value`, `nth_value`, `lag`, `lead`, `min`/`max … OVER`) or a scalar
subquery. The walk runs before type coercion, so each branch is still as written, except under
a `SubqueryAlias` or a view: a DataFrame source arrives analyzed, where a number branch may
already be a cast to text, so a cast branch there is not trusted. A number branch (Spark widens
to `DOUBLE` with ANSI on), a cast inside a `UNION` arm and a function outside the list keep
main's store. An explicit `CAST` to a number in the source reaches the
store as that number and is never judged.
aliases, filters, sorts, joins, `GROUP BY` keys, views and `UNION` arms that are all text. A
`CASE`, `coalesce`, other functions, an aggregate, or a cast inside a `UNION` arm is skipped:
it stores as on main, and Spark refuses it unless a branch is a number with ANSI on (a card
line). An explicit `CAST` to a number in the source reaches the store as that number and is
never judged. STORE-STRING-ASSIGN-1 part 2 (seat C, 2026-12-02): a `VALUES` cell counts as
text when it is a text literal, `NULL` or a text expression of the list above, and `text_origin`
lends the same walk to the Spark door's `VALUES` seat, which takes a text-into-`FLOAT`/`DOUBLE`
column only where this walk proves the text, so this rule refuses it.

A door that builds its own store (`INSERT OVERWRITE`, `BY NAME`, `MERGE`, `UPDATE`)
stores a top-level `TIMESTAMP` into a `DATE` or `STRING` column as a `CAST` that
[conform_stage.rs](conform_stage.rs) (`leaf_store`, `seam_one_arrow_cast`) places in
the plan, so the analyzer's session-zone kernels convert it as on `INSERT INTO`, never
Arrow's UTC cast (STORE-TIMESTAMP-UTC-1, 2026-11-30).

STORE-TIMESTAMP-NESTED-LEAF-1 (2026-12-18, unit CONT1): in `conform_stage.rs`,
`is_zone_leaf` now also marks a microsecond `TIMESTAMP` leaf bound for `DATE` or
`STRING` and a `TIMESTAMP_NTZ` leaf bound for `STRING`, inside a struct, an array,
a map value or a map key. `zone_partial_for` then builds a partial type, and the
zone seam kernel stores Spark's session-zone value on `INSERT OVERWRITE`, `MERGE`
insert and update, `UPDATE` and the DataFrame `writeTo`. Top-level leaves are
unchanged; a `TIMESTAMP_NTZ` leaf bound for `DATE` keeps the Arrow cast, which
already equals Spark.

SUBQUERY-SOURCE-COLUMN-CASE-1 (2026-12-18, unit CONT1): the new `outer_capture.rs`
is the plan and text detector every seat shares; it lives in `repark-iceberg`
because `repark-core` depends on `repark-iceberg`, not the reverse, so the DML seat
can reach it. `twin_bound_outer_names` walks each subquery's outer references
against the subquery's own scans and aliases, `captured_names` keeps names written
unqualified inside an expression subquery, and `captured_text_refusal` parses the
text only when a twin was found. `refusal` names the card and `is_refusal` matches it.

DML-NESTED-TARGET-PATH-CAPTURE-1 (2026-12-18, unit CONT1): the new
`qualifier_capture.rs` is the detector every seat shares; it walks the parsed
statement with a stack of scopes, and a CTE body and a non-lateral derived
table do not see the outer FROM. `capture_refusal` builds the refusal,
`refuse_capture` is the call the DML entry points use, `aliased_target_refusal`
carries the aliased-target rule of card DML-ALIASED-TARGET-FULL-NAME-1 to the
native door, and `is_refusal` matches the refusal.

JOIN-ALIAS-NESTED-PATH-CAPTURE-1 (2026-12-19, unit CONT2): DataFusion lets a
written qualifier of two or more parts match a relation of a shorter name, so
`t.a.x` was bound to a join alias `a` where Spark reads field `x` of column `a` of
`t`. `qualifier_capture/alias_path.rs` holds the `Respell` rewrite over the scopes
of `Capture`: at the top-level scope of a read, and at the statement scope of a
DELETE, UPDATE or MERGE when the first part names a relation, such a name becomes
a field access on the head (`t.a.x` becomes `t.a['x']`); a CTE of the same query
counts as an alias; an unaliased select item that is the name alone gets `AS <last
part>`. It refuses, naming the card: an unaliased select expression that holds
such a name, a later part that names an unaliased table, and a field part written
with an upper-case letter. `respell_sql` edits the text and checks the edit
against the rewritten statement. In `qualifier_capture.rs`,
`Capture::statement_refusal` and `Capture::assignment_refusal` refuse a DML name
whose second or third part is an alias and whose first part names no relation,
with Spark's UNRESOLVED_COLUMN; `aliased_target_refusal` (native door) also
refuses an aliased DELETE whose condition names a column through the alias. Tests
are in `qualifier_capture/alias_path/tests.rs`.

ROW-LEVEL-PARALLEL-1 (2026-12-22): a DELETE, UPDATE or MERGE reads its target in up to
`target_partitions` file groups and writes with one task per group. The tasks come from the
node that CTAS already used, `IcebergPartitionWriteExec` under DataFusion's
`CoalescePartitionsExec`, so there is no spawn site here.
[merge/target_table.rs](merge/target_table.rs) splits the files, contiguous and balanced by
bytes, and reads only the columns a query names. [row_level.rs](row_level.rs) picks the number of writers. A rewrite of K affected files opens
the smaller of K and `target_partitions`, so K files become about K files. A writer also gets
at least `datafusion.optimizer.repartition_file_min_size` bytes of source files (10 MiB), so
small files are merged. That is more than tidiness: a file per tiny source lets the next DELETE
empty every file it touches, and its snapshot is then `delete` where Spark records `overwrite`.
New rows of a merge-on-read statement, and of a MERGE that rewrites nothing, are dealt batch by
batch to `max-concurrent-files` writers, in a fixed order.
That setting is a cap there and for position-delete files. For a rewrite, as for CTAS, it only
chooses: 1 means one writer, and 2 or more means one per file group. The
[session guide](../../../../docs/guide/session-and-conf.md#iceberg-writers) has the table.
Rows that stay in their Iceberg partition are written
where they are read. Other rows of a partitioned table are hashed by partition value first, so
one value has one writer. Two shapes keep the one-task writer: a declared sort order, because it
sorts the whole input, and a partition field on a nested column, because the hash expression
names top-level columns. A failed writer stops the others.
Measurements: [the note](../../../../docs/perf/iceberg-row-level-writes-2026-12-22.md).

A statement that fails or is cancelled deletes every file it opened, finished or not. MERGE,
DELETE, UPDATE, INSERT and overwrite write through `Table::begin_write`: its `FileIO` records each
path that is opened, and its `WriteAttempt` deletes them when the statement returns an error or is
dropped. [statement_files.rs](statement_files.rs) `write_or_discard` wraps a write and its commit; a
new writer needs it or `begin_write`. Once the request to the catalog was sent, the files stay unless
the error is a commit conflict. [The note](../../../../docs/perf/iceberg-row-level-writes-2026-12-22.md#files-after-a-failure)
lists each case, why a conflict is proof, and what an object store keeps.

## I want to...

| ...do this | go to |
|---|---|
| Stage and commit an append or overwrite | the `append` or `overwrite` row |
| Change identity DELETE/UPDATE or conflict scope | the `predicate` row |
| Change how many files or tasks a row-level write uses | the `row-level` row |
| Change MERGE INTO semantics | the `merge` row |
| Change a statement write or the INSERT gate | the `statement` row |
| Ask whether a type pair may be written | [store_assign.rs](store_assign.rs) (`ansi_store_assignable`) |
| Change schema evolution or nested writes | the `evolution` row |
| Change partitioning, distribution or file order | the `partition` row |
| Change the micro-batch sink | the `offsets` row |
| Change table admin, refs or session confs | the `admin` row |
| Read the pre-condensation record | the history copy under Layout |
| Run the suite | `cargo test -p repark-iceberg write::` (all on `MemoryCatalog`) |

## Pointers

- Up: [../map.md](../map.md)
- Fork contract: `docs/ENGINE_CONTRACT.md` in the owned fork
- Pre-condensation record: [history copy](../../../../docs/history/map-ratchet-1/crates-repark-iceberg-src-write-map-2026-11-20.md)

## Debug

| Symptom | First check |
|---|---|
| SET/UNSET TBLPROPERTIES not landing | the action must be `.apply(tx)`'d and `tx.commit(catalog)` awaited |
| `append` rows land in one partition | fanout must pass each split group's own `PartitionKey`; inspect `DataFile.partition` |
| Streaming CTAS OOMs | use the `_from_stream` writers over `execute_stream()`, never `collect()` |
| A partitioned CTAS writes writers x values files | `hash_distribution` must wrap the input when the spec is partitioned and `writers > 1` |
| MERGE OOMs on a large target | the target must register through `register_target_scan`, never as a full-target `MemTable`; the join must build on the smaller side, which needs the scan's row count |
| MERGE produces duplicates | multiple-source-match must error like Spark; serializable commits carry `validate_no_conflicting_data` |
| Rejected MERGE OCC commit left Parquet files behind | abort must `FileIO::delete` writer-result paths only, never re-derive from manifests |

First checks: `cargo test -p repark-iceberg write::`. Escalate to: [../../map.md#debug](../../map.md).
