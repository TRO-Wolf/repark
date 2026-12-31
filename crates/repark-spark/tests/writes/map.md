# map — repark-spark/tests/writes

## Purpose

The Spark-door integration binary for writes: DML and DDL sessions, the write door's record,
staged publish and its cleanup, delete formats, store kernels, catalog cells and temp-view
write targets. One module per former `tests/*.rs` file; a test's name is `<module>::<name>`.
See [../map.md](../map.md).

## Contents

- `main.rs` — one `mod` line per module: `ctas_query_failure_cleanup`, `ddl_sessions`, `declared_sorted_tighten`, `delete_format_guard`, `dml_sessions`, `hadoop_discovery_catalog_cells`, `posdel_batch_door`, `post_publish_outcome`, `read_after_own_commit`, `staged_publish_cleanup`, `store_kernel_registry`, `temp_view_write_target`, `update_subquery_refusal`, `write_door_record`.

- [declared_sorted_tighten.rs](declared_sorted_tighten.rs) — Spark-door execution pins that `tightenNulls` elides `SortExec` for nullable `ORDER BY ts` keys, while hint mode keeps it. Tightened-source CTAS, derived expressions, EXISTS subqueries, cache remints, lazy `into_view`, and bare/two-part catalog names refuse without publishing the sink. All-nullable projection CREATE and INSERT remain allowed. EAGER-BUDGET-1 step 2 (2026-09-13): the cache-materialize call site passes `None` for the new `max_total_bytes` parameter; the
  pinned refusal is unchanged.
  **ICE-VIEWS-1 / V-001 (2026-09-22):** CREATE VIEW over a tightened source
  refuses before the catalog write — including the facade's
  `/* repark:bare-name */` marked spelling, which is a registered-catalog
  write, not a session view — while an untightened CREATE VIEW persists and
  reads back; a session `CREATE TEMPORARY VIEW` over the tightened source
  serves the source rows byte-for-byte (IPI-40 PR6a1,
  `session_scoped_temp_view_serves_and_select_into_stays_allowed`) and SELECT
  INTO stays allowed; `ALTER VIEW … AS` keeps its own refusal ahead of the tighten
  error.

- [ddl_sessions.rs](ddl_sessions.rs) — CTAS
  end-to-end, namespace-`location` on a strict catalog (ADV-1 / N5), the BUG-001 dual-key
  property pin, the `spark.catalog` metadata surface, and the config-driven memory catalog —
  all on memory/local catalogs (AWS-free).
  **CATALOG-1 (2026-09-26):** `config_driven_memory_catalog_registers_and_runs` declares the memory
  catalog with the `catalog-impl` long form — a bare `type=memory` now refuses at first use like Spark.

- [dml_sessions.rs](dml_sessions.rs) — `session_sql_bare_dml_applies_eagerly` — the F-BR-2 bare-
  `INSERT` eager-apply trap through
  `session.sql` (memory catalog, AWS-free).

- [write_door_record.rs](write_door_record.rs) — **WRITE-SPINE-1 step 3a round 2 (2026-10-24):**
  the runtime door record on a production-built Spark session over a memory catalog. One
  statement per Spark door, each followed by `last_write_doors`: `INSERT … SELECT` D1,
  `INSERT … BY NAME` D3, a positional `INSERT` into an `accept-any-schema` table D3, `INSERT
  OVERWRITE` D4, `REPLACE WHERE` D5, CTAS D6, MERGE insert and `INSERT *` D7, MERGE whole-struct
  update and `SET *` D8, MERGE field update and top-level leaf update D9, a two-arm MERGE
  `[D8, D7]`, `UPDATE` D10, `DELETE` and `SELECT` nothing, an `INSERT` with a write option D2;
  a second session with a session write conf records D2 for a plain `INSERT` and nothing for
  the next `SELECT`. **Round 3 (2026-10-24, ruling Q9):**
  `an_update_the_fork_provider_runs_records_the_update_door` runs an `UPDATE` with no `WHERE`,
  which the fork provider runs, and asserts D10 and the stored `k = 5`. **Round 4 (2026-10-24,
  verifier S1-1 and S2):** `a_merge_records_each_door_once_however_many_arms_take_it` (two field
  assignments and two insert arms record `[D9, D7]`; the dedupe mutant reds it) and
  `a_merge_whole_column_update_records_the_cast_path_it_takes` (whole `ARRAY<INT>`,
  `MAP<STRING, INT>` and `ARRAY<STRUCT<…>>` columns record D8, leaf `TIMESTAMP` and
  `TIMESTAMP_NTZ` columns D9). Risk: a branch that
  writes without recording, or a record that survives into the next statement.

- [store_kernel_registry.rs](store_kernel_registry.rs) — **ICE-STRUCT-PAIRING-1 build round 2
  (2026-10-14), parity row R-013:** at session build the Spark door resolves every name of
  `store_cast::BY_NAME_STORE_KERNELS` and of `store_cast::NS_WALL_KERNEL_NAMES`; each table
  entry names its own kernel, and the wall names equal `repark-functions`' constants. The ANSI
  door's twin is `repark-sql/tests/ansi_store_kernel_registry.rs`.
  **WRITE-SPINE-1 step 1b (2026-10-24):**
  `missing_wall_kernel_refuses_instead_of_storing_utc`. In New York a session
  holding `__repark_cast_timestamp_ntz__` stores `2026-01-02 03:04:05.123456+00:00`
  written `BY NAME` into a `TIMESTAMP_NTZ` column as wall `1767305045123456`.
  Deregistered, it refuses with an internal error naming the kernel, leaving the
  table empty. Main stored the UTC wall. Risk: without the kernel a session stores
  a wall shifted by the zone offset, silently.

- [update_subquery_refusal.rs](update_subquery_refusal.rs) —
  **ICE-STRUCT-PAIRING-1 exception round (2026-10-15), owner rulings 74(a) and 90(a):** the
  Spark SQL door. `UPDATE t SET col = (SELECT col FROM t_src)` and the subquery with its own
  `WHERE`, under `WHERE true`, `WHERE id IN (0, 3)` and no `WHERE`, refuse with the ruling 90
  text and leave both rows as seeded: for a flat INT column
  (`ruling_74_a_flat_int_update_from_a_subquery_refuses_on_the_spark_door`) and a struct
  column fed reordered and in order
  (`ruling_90_a_struct_update_from_a_subquery_refuses_on_the_spark_door`).
  `the_identity_update_from_a_subquery_still_stores_on_the_spark_door` holds `WHERE id = 0` to
  Spark's value on the same three columns.
  `ruling_90_a_an_update_from_a_subquery_refuses_for_every_column_type` holds the refusal and
  the unchanged table for twelve column types (STRING, BIGINT, DOUBLE, DECIMAL, BOOLEAN, DATE,
  TIMESTAMP, TIMESTAMP_NTZ, ARRAY, MAP, a nested struct, an array of structs) under
  `WHERE true`. The ANSI door's twin is `repark-sql/tests/ansi_update_subquery_refusal.rs`.
  **Owner ruling 95 (2026-10-15):** every refused cell also reads, before and after the
  statement, the table's current snapshot id, its snapshot count, its metadata location and the
  file names under its `metadata/` directory, through the session's own catalog, and fails on
  any change.
  `ruling_95_an_update_from_a_subquery_that_matches_no_row_refuses_on_the_spark_door` holds the
  same refusal under `WHERE false` and `WHERE id BETWEEN 100 AND 200` (a filter the identity
  path declines that matches no row; `WHERE id > 100` is a scalar comparison the identity path
  runs) for the INT column and both struct sources: 12 cells.
  `ruling_95_the_whole_refused_family_answers_one_text_on_the_spark_door` collects the text of
  every refused cell of the file (42 cells) and holds them, the door's
  `Error during planning: ` prefix removed, to the one ruling 90 text;
  `ruling_95_the_refusal_names_no_data_deleting_action_on_the_spark_door` holds that no text
  names `DROP`, `DELETE`, `TRUNCATE`, `OVERWRITE`, `REPLACE`, `PURGE`, `expire` or
  `remove_orphan`, in any case.
  **UPDATE-SET-SUBQUERY-WALK-1 (2026-10-15, owner rulings 99 (c) and 110):**
  `ruling_99_c_a_scalar_subquery_inside_the_set_expression_refuses_on_the_spark_door` holds
  `SET v = 1 + (SELECT v FROM src)`, `COALESCE((SELECT v FROM src), 0)` and
  `CASE WHEN true THEN (SELECT v FROM src) ELSE 0 END`, each under `WHERE true` (the identity
  path does not run), to the ruling-90 text with both seeded rows unchanged.

- [staged_publish_cleanup.rs](staged_publish_cleanup.rs) — **STAGED-PUBLISH-CLEANUP-1 (2026-11-04):** the Spark door's staged CTAS, RTAS and CREATE TABLE publishes (the D2 table and nine probes); `pins: staged-publish-cleanup-1/C-001`. CORPUS-CHECKER-REPAIR-1 (2026-11-13): all 39 rows, kill and rename emulated.

- [hadoop_discovery_catalog_cells.rs](hadoop_discovery_catalog_cells.rs) — **CORPUS-CHECKER-REPAIR-1 (2026-11-13):** 84 hadoop-discovery catalog rows (D8), both doors, exact class-and-text goldens, no state change, negative controls.

- [ctas_query_failure_cleanup.rs](ctas_query_failure_cleanup.rs) — **CTAS-QUERY-FAILURE-CLEANUP-1 (2026-11-11):** failing CTAS creates (F1–F6 × sql/cor × hadoop/memory × v2/v3) leave no metadata and refuse on every read (RePark text); fast path leaves no data; K1 writes nothing, K2 keeps success metadata, K4 keeps the live table, K3 keeps the options stray.

- [post_publish_outcome.rs](post_publish_outcome.rs) — **ICE-POST-PUBLISH-OUTCOME-1 (2026-10-28):** a CTAS and an RTAS whose session name refresh fails after the publish report the committed outcome, and the next statement lists the table once the refresh recovers. A catalog failure before the publish still fails and leaves no table (the control). A fault-injecting catalog wrapper arms the failure after the publish. Red on `321c6095` (`Err("Unexpected => table listing unavailable")`), green at `24e0c3c7`.
  The round-4 records (C-005/C-006 listing references, C-008 gate runs at `78827c24`) live in its unit's sidecar; this file pins none of them.

- [read_after_own_commit.rs](read_after_own_commit.rs) — the Spark door's read after the session's own INSERT commit while another statement holds the older table: the commit waits at a one-shot gate in a memory catalog; the read sees both rows, and the other statement's next load still gets the older metadata. One test: `a_read_after_its_commit_answers_it_while_a_statement_holds_the_older_table`.

- [delete_format_guard.rs](delete_format_guard.rs) — **RP-61-POSDEL-FORMAT-REPIN-1 (2026-10-28): the post-revert contract.** 24 tests, looped over Avro and ORC where a format applies, on v2 merge-on-read tables. An inherited Avro or ORC delete format writes position deletes in the data format on the RePark route (DELETE, UPDATE), the fork route (`BETWEEN` DELETE, IN-list DELETE, `BETWEEN` UPDATE) and MERGE, each reading back: DELETE `[0, 4]`, UPDATE `[0, 4, 11, 12, 13]`, one delete file each. An explicit avro or orc `write.delete.format.default` holds on every route; explicit Parquet on Avro data writes Parquet. The case-varied targets (`ICE.NS.T`, `ice.NS.t`, `ice.ns.T`) and the branch-qualified targets match the Parquet outcome on the same statement. A branch DML or MERGE on an inherited Avro or ORC table commits on the branch (comment-prefixed too); a session WAP branch is created and committed on. The upper-case `MERGE-ON-READ` mode runs copy-on-write on the fork route and on the branch DELETE; the RePark route still writes a delete file. The Parquet controls and the BUG-001 pin are unchanged. The interim ICE-DELETE-FORMAT-GUARD-1 tests are gone; their clause ids stay in its merged ledger and sidecar.
  (the lock/route/gate measurements, the verification and the merge are records in its unit's sidecar; this file pins none of them)

- [posdel_batch_door.rs](posdel_batch_door.rs) — **RP-60-POSDEL-REPIN-1 (2026-10-27):** the Spark-door pins of the fork repin to `ea0b7741` (F-POSDEL-BATCH-1, fork `#374`), on a format-v2 merge-on-read table partitioned by `(m, months(d))`. `bulk_mor_delete_past_one_batch_completes_and_survivors_match` (`write.delete.position-delete-batch-rows` at `7`): a `DELETE … WHERE d BETWEEN` deletes 40 rows across more than five batches; survivor ids exact. `batch_rows_property_below_one_is_refused_through_the_door` (at `0`): the DELETE refuses naming the property, rows and current snapshot unchanged; red on the old pin `d80a2884` (the DELETE deleted 40 rows, exit 101), green on `ea0b7741`. `whole_partition_delete_still_takes_the_metadata_door` (`WHERE m = 4`, a whole identity partition value, since the metadata door translates no DATE literal): deleted-data-files 1, total-delete-files 0. `binary_op_range_delete_takes_the_repark_writer_not_the_fork` (the control, at `0`): `>= AND <` on `d`, a top-level `BinaryOp`, takes RePark's own writer, which the RP-POSDEL-BATCH-2 unit flips. It proves C-003 and C-004 only; C-001, C-002 and C-007 are builder lock and gate measurements in rp-60-posdel-repin-1's sidecar. **RP-POSDEL-BATCH-2 (2026-10-28, PR #1203):** the same file gains the pins of the batched RePark writers, on the same fixture. `binary_op_range_delete_takes_the_batched_repark_writer` is RP-60's control renamed and flipped: `>= AND <` on `d` at `0` now refuses naming the property, rows and snapshot unchanged; at `7` the survivors are exact. `identity_in_delete_refuses_batch_rows_below_one`, `identity_in_update_refuses_batch_rows_below_one`, `mor_merge_refuses_batch_rows_below_one` and `cow_identity_in_delete_refuses_batch_rows_below_one` each refuse at `0`, rows and snapshot unchanged, red on `321c6095`, green at head. `identity_in_delete_past_one_batch_completes_and_survivors_match` and `mor_merge_past_one_batch_completes_and_survivors_match` complete at `7`, survivors exact; green on the base too, so they guard completion, not the fix. The copy-on-write identity `UPDATE` door is measured at head, not pinned here (ledger C-015). C-015, C-016, C-020 and C-021 are verifier round-1 measurements in rp-posdel-batch-2's sidecar, not pinned here.

- [temp_view_write_target.rs](temp_view_write_target.rs) — **SPARK-DOOR-TEMP-VIEW-TARGET-1 (2026-10-29, AUD-006):** a temporary view's name on a one-part write target, through a `SparkDialect` `ReparkSession`, a memory catalog, the table seeded `1,2,3` and the view over `SELECT 99 AS id`. 12 tests: eight refusal pins (DELETE, UPDATE and MERGE INTO on copy-on-write and merge-on-read, INSERT, INSERT OVERWRITE, TRUNCATE TABLE; quoted, upper-case and home-qualified spellings) and four controls (no view in scope, a view with another name, a qualified name, and write options on a view name). Each refusal asserts the class token, the statement's shape, the table reading `1,2,3` and the view `99`. Seven refusal pins are red on the base; the TRUNCATE pin passes there (its route already answers Spark's class); its base-red record is in the ledger.
  The write-options control is `a_view_name_with_write_options_still_holds_the_table`.
  The suite counts are a records entry in the unit's ledger; this file pins none of them.

## Pointers

- Up: [../map.md](../map.md)
