# map — python/repark/tests/writes

## Purpose

The Iceberg write path: INSERT, INSERT OVERWRITE, CTAS/RTAS, MERGE, UPDATE and DELETE on both doors, DataFrame writers (`write`, `writeTo`), write options/session confs, ordering, concurrent commits.

FACADE-TESTS-LAYOUT-1 (2026-10-19); rules in
[../map.md](../map.md) "Layout".

## Contents
- [test_store_string_assign_1.py](test_store_string_assign_1.py), [part2](test_store_string_assign_1_part2.py), [update](test_store_string_assign_1_update.py), [cells](_store_string_assign_1.py), [oracle](store_string_assign_1_spark_oracle.json) — STORE-STRING-ASSIGN-1: 556 `INSERT`, 58 `part2`, 440 `UPDATE` (G9-003, +96 d1, +60 r3).
- [test_a13_ctas_fallback.py](test_a13_ctas_fallback.py) — CTAS under ``register_memory_catalog``.
- [test_insert_overwrite_const_cast_1_narrow.py](test_insert_overwrite_const_cast_1_narrow.py) — INSERT-OVERWRITE-CONST-CAST-1: 417 cells.
- [signed_zero](test_signed_zero_update_in_list_1.py) — SIGNED-ZERO-UPDATE-IN-LIST-1: `UPDATE`/`DELETE` with `v IN (w)`, `(w, 5.0D)`, `(5.0D, w)`, `NOT (v NOT IN (w))`, orders/`DOUBLE`/`FLOAT`/modes match Spark ±0/NaN; `=`/`SELECT` controls; `v IN (-0.0D)` partition over main.
- [dml_common_expr](test_dml_common_expr_1.py), `test_dml_struct_field_1.py`, `test_cow_update_unmatched_1.py` — DML-COMMON-EXPR-1, DML-STRUCT-FIELD-1, COW-UPDATE-UNMATCHED-1: DML.
- [store](test_string_cast_silent_1_store.py), [all_text](test_string_cast_silent_1_all_text.py) — STRING-CAST-SILENT-1: text to `FLOAT`/`DOUBLE` refuse; 262 cells.
- [test_store_timestamp_utc_1.py](test_store_timestamp_utc_1.py) — STORE-TIMESTAMP-UTC-1: 636 cells, `TIMESTAMP` to `DATE`/`STRING`; 12 card lines.
- [test_cast_overflow_insert_1.py](test_cast_overflow_insert_1.py) — CAST-OVERFLOW-INSERT-1: overflow replay; `test_vo4_1_insert_into_overwrite_reports_arity_first`: arity first (WS2-29).
- [test_ctas_division_writeback.py](test_ctas_division_writeback.py) — CTAS division pins.
- [test_ctas_view_typed.py](test_ctas_view_typed.py) — CTAS from a parquet temp view.
- [test_dml_b_partition_overwrite.py](test_dml_b_partition_overwrite.py) — INSERT OVERWRITE PARTITION (DML-B).
- [test_dml_c_truncate.py](test_dml_c_truncate.py) — DML-C: TRUNCATE TABLE.
- [test_dml_subquery_parity.py](test_dml_subquery_parity.py), `test_dml_subquery_alias_shadow_1.py` — DML subquery rows (G3-E8, DML-SUBQUERY-ALIAS-SHADOW-1).
- [test_enc_1.py](test_enc_1.py) — ENC-1 — writers refuse ``encryption.key-id`` tables.
- `test_exists_over_aggregate_1.py` — **EXISTS-OVER-AGGREGATE-1 (2026-12-17):** refused writes keep rows/snapshot; rewrites/DataFrame writers store Spark 4.1.2 rows, COW/MOR, ANSI on/off; `test_group_by_with_modifier.py` — **GROUP-BY-MODIFIER-DROP-1 (2026-12-17):** Spark 4.1.2 reads/writes; refused writes keep rows; `test_group_by_position_and_literal_keys.py` — **WR2 (2026-12-17):** 4.1.2 pins for position keys, literal keys and DataFrame grouping-set key names.; `test_table_sample_refused.py` — **CONT1 (2026-12-18):** TABLESAMPLE refused; writes unchanged.; `test_aliased_dml_target_full_name.py` — **CONT1 (2026-12-18):** Aliased full name raises UNRESOLVED_COLUMN.; `test_nested_timestamp_store_session_zone.py` — **CONT1 (2026-12-18):** Nested TIMESTAMP stores session-zone value.; `test_correlated_not_in_null_key.py` — **CONT1 (2026-12-18):** Correlated NOT IN answers around NULL.; `test_not_in_subquery_nested_refused.py` — **CONT1 (2026-12-18):** Nested NOT IN, nullable side refused.; `test_subquery_source_column_case.py` — **CONT1 (2026-12-18):** Case-twin binds subquery column or refused.; `test_subquery_nested_path_capture.py` — **CONT1 (2026-12-18):** Nested path captured by a subquery relation is refused.; `test_hive_grouping_sets_exact.py` — Hive grouping sets. `test_standard_grouping_keys.py` — aliases, joins, key collisions, nullable XOR, retries. `test_native_dml_aliased_target_suffix.py` — **CONT2 (2026-12-19):** native door; aliased DELETE/UPDATE targeting by name part refused; unchanged.; `test_in_list_scalar_subquery.py` — Scalar `IN ((q))`, ANSI guards, writes, empty snapshots and failed create retries.; `test_join_alias_struct_path.py` — **CONT2 (2026-12-19):** `t.a.x` by join alias is Spark field; DML, MERGE star forms, refusals.; `test_grouping_id_mixed_list.py` — **CONT2 (2026-12-19):** `grouping_id()` on mixed GROUP BY = Spark; refusals.; `test_grouping_id_mixed_list_seats.py` — **CONT2 (2026-12-19):** same by clause/block/write kind.; `test_grouping_id_mixed_list_words.py` — **CONT2 (2026-12-19):** `grouping_id`-only word leaves list alone.
- [test_ice_array_insert_1.py](test_ice_array_insert_1.py) — ICE-ARRAY-INSERT-1 — array-column inserts answer Spark 4.1.2 on every door.
- [test_ice_avro_name_1.py](test_ice_avro_name_1.py) — ICE-AVRO-NAME-1 — invalid-Avro-name partition columns write/read back.
- [test_ice_dyn_overwrite_1.py](test_ice_dyn_overwrite_1.py) — Dynamic ``partitionOverwriteMode`` pins (ICE-DYN-OVERWRITE-1).
- [test_ice_dyn_overwrite_1_by_name.py](test_ice_dyn_overwrite_1_by_name.py) — ``partitionOverwriteMode`` pins for BY NAME/column-list overwrites (ICE-DYN-OVERWRITE-1).
- [test_ice_evo_dml_1.py](test_ice_evo_dml_1.py) — ICE-EVO-DML-1 — DML after ADD / RENAME COLUMN, no write since, answers Spark.
- [test_ice_list_null_1.py](test_ice_list_null_1.py) — ICE-LIST-NULL-1: DELETE/UPDATE with IS NULL on nested columns answer Spark.
- [test_ice_merge_append_1.py](test_ice_merge_append_1.py) — ICE-MERGE-APPEND-1 pins: an INSERT commits through ``merge_append``.
- [test_ice_merge_schema_1.py](test_ice_merge_schema_1.py) — IPI-19 + IPI-56 + IPI-37 — schema evolution on write.
- [test_ice_meta_delete_1.py](test_ice_meta_delete_1.py) — ICE-META-DELETE-1 — DELETE over whole files deletes them, both modes; recorder `--check`; see "PARITY-LIVE-RERECORD-1 (2026-10-20)".
- [test_empty_dml_shared_guard_1.py](test_empty_dml_shared_guard_1.py) — **EMPTY-DML-SHARED-GUARD-1 (2026-11-08):** Step 0.3 empty-DML on `repark.sql()` and `spark.sql()` over v2-cow/v2-mor/v3, uuid tables, refused wrappers; traces to [empty_dml_shared_guard_1_spark_oracle.json](empty_dml_shared_guard_1_spark_oracle.json), 75 Spark 4.1.2 cells.
- [test_ntz_delete_zone_shift_1.py](test_ntz_delete_zone_shift_1.py), [cells](_ntz_delete_zone_shift_1_cells.py), [recorder](_record_ntz_delete_zone_shift_1.py), [oracle](ntz_delete_zone_shift_1_spark_oracle.json) — **NTZ-DELETE-ZONE-SHIFT-1:** 42 Spark cells.
- [test_pre_epoch_day_partition_1.py](test_pre_epoch_day_partition_1.py), [cells](_pre_epoch_day_partition_1_cells.py), [recorder](_record_pre_epoch_day_partition_1.py), [oracle](pre_epoch_day_partition_1_oracle.json) — **PRE-EPOCH-DAY-PARTITION-1, ICE-DECIMAL-WRITE-PRECISION-1:** 69 Spark cells; both cards list them.
- [test_native_dataframe_write_silent_1.py](test_native_dataframe_write_silent_1.py), [_native_dataframe_write_silent_1_cells.py](_native_dataframe_write_silent_1_cells.py), [native_dataframe_write_silent_1_main.json](native_dataframe_write_silent_1_main.json) — **NATIVE-DATAFRAME-WRITE-SILENT-1 (2026-11-13):** 2436 cells, both doors: 399 native writes refuse unchanged; rest: main outcome/rows/snapshots/files; workarounds/views/paths pinned.
- [test_ice_occ_scoped_1.py](test_ice_occ_scoped_1.py) — ICE-OCC-SCOPED-1 — storms: disjoint-key and MoR range serial outcome; others Spark's record.
- [test_ice_orc_avro_1.py](test_ice_orc_avro_1.py) — IPI-41 — ORC/Avro: write/read/DELETE/UPDATE/MERGE. **RP-61 (2026-10-28):** `test_mor_delete_on_orc_writes_orc_delete_file` expects `[[0, "ORC", 3], [1, "ORC", 1]]` for `DELETE … WHERE id = 1`. `test_mor_delete_on_avro_or_orc_reads_back` (AUD-003): insert 0-4, `DELETE … BETWEEN 1 AND 3`; read `[0, 4]`, files `[[0, FORMAT, 5], [1, FORMAT, 3]]`. ICE-DELETE-FORMAT-GUARD-1 C-007 superseded.
- [test_ice_overwrite_mode_1.py](test_ice_overwrite_mode_1.py) — ICE-OVERWRITE-MODE-1 — Spark's overwrite partition set on every facade overwrite door.
- [test_ice_overwrite_mode_1_transform.py](test_ice_overwrite_mode_1_transform.py) — ICE-OVERWRITE-MODE-1 — ``writeTo(t).overwritePartitions()`` on specs that hold a transform.
- [test_ice_rowid_order_1.py](test_ice_rowid_order_1.py) — ICE-ROWID-ORDER-1: one statement's v3 row ids are deterministic.
- [test_ice_rtas_byname_1.py](test_ice_rtas_byname_1.py) — ICE-RTAS-BYNAME-1 — ``INSERT … BY NAME`` on the Spark door, plus the RTAS operation pins.
- [test_ice_session_write_conf_1.py](test_ice_session_write_conf_1.py) — ICE-SESSION-WRITE-CONF-1 — session ``spark.sql.iceberg.*`` write confs reach every write.
- [test_ice_session_write_conf_1_paths.py](test_ice_session_write_conf_1_paths.py) — ICE-SESSION-WRITE-CONF-1 paths — the session write confs on every remaining door.
- [test_ice_sorted_insert_1.py](test_ice_sorted_insert_1.py) — ICE-SORTED-INSERT-1 — plain INSERT sorts and stamps per the declared order.
- [test_ice_sorted_insert_2.py](test_ice_sorted_insert_2.py) — ICE-SORTED-INSERT-1 round 3 — RePark-owned rewrites sort and stamp like Spark.
- [test_ice_spark_table_1.py](test_ice_spark_table_1.py) — ICE-SPARK-TABLE-1 — RePark writes into a Spark-created Iceberg v2 CoW table.
- [test_ice_struct_pairing_1.py](test_ice_struct_pairing_1.py) — ICE-STRUCT-PAIRING-1 compares UPDATE, MERGE and INSERT struct pairing to Spark. One xdist group shares one replay.
- [test_ice_struct_pairing_1_exception.py](test_ice_struct_pairing_1_exception.py) — ICE-STRUCT-PAIRING-1 exception round: every recorded update-from-subquery cell answers or refuses like Spark.
- [test_ice_struct_pairing_1_round3.py](test_ice_struct_pairing_1_round3.py) — ICE-STRUCT-PAIRING-1 round 3: round-3 cells, Spark-like. **WRITE-SPINE-1 step 2 fix round 1 (2026-10-25):** `test_the_partition_carve_out_refuses_with_the_workaround` holds 106 carve-out cells (step (2) evidence file).
- [test_ice_v3_write_default_1.py](test_ice_v3_write_default_1.py) — ICE-V3-WRITE-DEFAULT-1 — omitted columns fill from ``write_default`` on every write path.
- [test_ice_wap_branch_1.py](test_ice_wap_branch_1.py) — WAP and branch MERGE, including divergent target snapshots.
- [test_ice_write_df_1.py](test_ice_write_df_1.py) — U7 PR1 — DataFrame writer surface: ``save(name)``, ``bucketBy`` and ``output-spec-id``.
- [test_ice_write_df_1_edges.py](test_ice_write_df_1_edges.py) — U7 PR1 round 2 — Spark's answers for the writer shapes the first review found unpinned.
- [test_ice_write_df_2.py](test_ice_write_df_2.py) — U7 PR2 — DataFrame writer semantics: saveAsTable overwrite, branch option, overwrite().
- [test_ice_write_df_2_doors.py](test_ice_write_df_2_doors.py) — U7 PR2 slice-2 round 3 — `isolation-level` door by door, and nested binding residues.
- [test_ice_write_df_2_overwrite.py](test_ice_write_df_2_overwrite.py) — U7 PR2 slice 2 — ``DataFrameWriterV2.overwrite(condition)`` is Spark's overwrite by filter.
- [test_ice_write_options_1.py](test_ice_write_options_1.py) — ICE-WRITE-OPTIONS-1 — DataFrame write options on Iceberg writes.
- [test_ice_write_options_1_rebase.py](test_ice_write_options_1_rebase.py) — ICE-WRITE-OPTIONS-1 run 22b — write options across the paths main added under them.
- [test_ice_write_options_rp_1.py](test_ice_write_options_rp_1.py) — ICE-WRITE-OPTIONS-RP-1 — a caller ``replace-partitions`` summary value wins.
- [test_ice_write_refusals_1.py](test_ice_write_refusals_1.py) — U6 WRITE-REFUSALS — refusal parity on `write.spark.accept-any-schema` tables.
- [test_ice_write_sql_1.py](test_ice_write_sql_1.py) — U8 WRITE-SQL PR1 and PR2 — REPLACE WHERE, INSERT PARTITION, bucketed INSERT, nested SET.
- [test_insert_store_assign.py](test_insert_store_assign.py) — Non-MERGE write-path ANSI store-assignment gate (WI-1) — the `INSERT OVERWRITE` door.
- [test_io_bucket_cluster_1.py](test_io_bucket_cluster_1.py) — io-bucket-cluster-1 pins: bucketBy / sortBy / clusterBy writer surface.
- [test_merge_differential_parity.py](test_merge_differential_parity.py) — MERGE INTO differential rows (gap G3, record-side) — post-MERGE table vs live Spark.
- [test_merge_insert_scope.py](test_merge_insert_scope.py) — MERGE ``WHEN NOT MATCHED`` source-only resolution scope.
- [test_explain_dml_write_1.py](test_explain_dml_write_1.py) — EXPLAIN-DML-WRITE-1 (2026-10-21, rulings 138, 140 to 142): on `repark.sql()` and Spark SQL, `EXPLAIN ANALYZE` and `PREPARE` of `DELETE`, `UPDATE`, `INSERT` and `MERGE` (plain, `IN (SELECT …)`, `VERBOSE`, `PREPARE` around `EXPLAIN ANALYZE`, parameterised `PREPARE`) refuse; hold rows/snapshots/files; `EXECUTE p` finds nothing; controls: `EXPLAIN` write, `EXPLAIN [ANALYZE] SELECT`, `df.explain("cost")`, bare `IN`. Iceberg seeds behind `IcebergTableScan`; `MERGE` on `repark.sql()`: DataFusion plan refusal.
- [test_merge_into.py](test_merge_into.py) — R-MERGEINTO — ``DataFrame.mergeInto`` builder lowers to existing SQL MERGE.
- [test_merge_scan_prune_semantics.py](test_merge_scan_prune_semantics.py) — MERGE scan-prune / residual-probe hardening — M1, M5, M6, M7 (r1 / r2 / r3 / r11).
- [test_merge_semantics_audit.py](test_merge_semantics_audit.py) — MERGE-audit corpus — green pins for gap-map holes verified in the MERGE audit.
- [test_merge_source_once.py](test_merge_source_once.py) — MERGE reads its source once: each source-once case runs on the Spark door in merge-on-read and copy-on-write, ANSI on and off, and must meet the bar that Spark's recording meets; the four held sources that meet it today; the build-time and runtime refusals of `repark.merge.max-source-fraction`.
- [test_merge_store_assign.py](test_merge_store_assign.py) — MERGE INSERT/UPDATE ANSI store-assignment gate (audit M9 / BL-4, repros r13b/r13c).
- [test_mw9_delete_granularity.py](test_mw9_delete_granularity.py) — MW-9: facade Spark `.sql()` honors `write.delete.granularity`.
- [test_partition_value_audit.py](test_partition_value_audit.py) — Write-path partition-key VALUE audit — CTAS + INSERT vs live Spark 4.1.2 + Iceberg.
- [test_profiles1_table_properties.py](test_profiles1_table_properties.py) — `write.*` table-property pins — REVIEW-FIX-8 (RF-4, Q-40).
- [test_repark_sql_update_subquery_where_1.py](test_repark_sql_update_subquery_where_1.py) — REPARK-SQL-UPDATE-SUBQUERY-WHERE-1: ``repark.sql()`` refuses a subquery in a DML WHERE. EXPLAIN-DML-WRITE-1 (2026-10-21, ruling 140): P-E3, P-E4, P-P1 to P-P4: ruled text (before G3-E8).
- [test_repark_sql_update_subquery_where_1_spark_door.py](test_repark_sql_update_subquery_where_1_spark_door.py) — REPARK-SQL-UPDATE-SUBQUERY-WHERE-1 Spark door: subquery DML refuses. EXPLAIN-DML-WRITE-1 (2026-10-21, rulings 138 and 140): P-S1 to P-S3 assert ruled `PREPARE` text; plain-predicate `PREPARE` refuses (`test_a_plain_predicate_prepare_refuses`).
- [test_temp_view_write_target.py](test_temp_view_write_target.py) — **SPARK-DOOR-TEMP-VIEW-TARGET-1 (2026-10-29, AUD-006):** facade (table `1,2,3`, view `t` over `SELECT 99 AS id`): 11 refusal pins assert class token, table/view held; 14 controls write table.
- [test_temp_view_name_case.py](test_temp_view_name_case.py) — **SPARK-DOOR-TEMP-VIEW-TARGET-1 fix round 1 (2026-10-29):** 218 cases: each spelling (`t`, `T`, `` `T` ``, `` `t` ``) reads view (default); writes refuse, table unchanged; under `spark.sql.caseSensitive=true` names verbatim; `writeTo` refuses view name; `insertInto`, `saveAsTable`, `createOrReplace` write table; `ns.t` writes table.
- [test_temp_view_name_fold.py](test_temp_view_name_fold.py) — **SPARK-DOOR-TEMP-VIEW-TARGET-1 fix rounds 2 and 3 (2026-10-29, 2026-10-30):** 350 cases: created under one `spark.sql.caseSensitive` rule, looked up under other, reads/writes stored name; non-ASCII: Unicode lower-casing (default), exact (`true`); catalog APIs find non-ASCII/digit-led view; `createOrReplaceTempView` refuses unparsable name.
- [test_temp_view_ddl_target_1.py](test_temp_view_ddl_target_1.py) — **SPARK-DOOR-TEMP-VIEW-DDL-1 (2026-11-02, AUD-015; fix rounds 1-3):** 539 cases: `ALTER TABLE` on view refuses (Spark 4.1.2 text); leading-semicolon (`test_a_leading_semicolon_*`), `DROP identifier` (`test_a_bare_identifier_word_*`), quoted-target, RePark-only prefix spellings refuse, table held; digit-leading names (`test_a_digit_leading_view_*`) refuse ALTER/write heads; `RENAME TO` renames; `DROP TABLE` drops view; double-quoted DROP/TRUNCATE refuses.
- [test_update_set_subquery_walk_1.py](test_update_set_subquery_walk_1.py) — UPDATE-SET-SUBQUERY-WALK-1: ``repark.sql()`` refuses a scalar subquery anywhere in SET.
- [test_write_body_carriers_1.py](test_write_body_carriers_1.py) — WRITE-BODY-CARRIERS-1: CTAS body refuses at parse. EXPLAIN-DML-WRITE-1 (2026-10-21, rulings 136, 138 and 141): `test_wrappers_refuse_their_write` (`test_wrappers_keep_running_their_write` before): bodies under `EXPLAIN ANALYZE`, prepared `INSERT`s refuse; tables hold.
- [test_write_distribution_1.py](test_write_distribution_1.py) — WRITE-DISTRIBUTION-1 — hash distribution rule before a partitioned Iceberg write.
- [test_write_distribution_2.py](test_write_distribution_2.py) — WRITE-DISTRIBUTION-2 — hash distribution rule on stream write paths.
- [test_write_order_dist_1.py](test_write_order_dist_1.py) — WRITE-ORDER-DIST-1 — ALTER TABLE WRITE ORDERED/DISTRIBUTED BY and writes they shape.
- [test_writer_v2.py](test_writer_v2.py) — Facade tests for DataFrameWriterV2 (writeTo), path parquet, sortWithinPartitions, partition transforms, and F.weekday.
- [_record_dml_subquery_goldens.py](_record_dml_subquery_goldens.py) — Record mode for the G3-E8 DML-subquery corpus — re-derive every Spark half from live Iceberg.
- [_record_ice_append_storm_1.py](_record_ice_append_storm_1.py) — Record the ICE-APPEND-RETRY-1 insert-storm Spark oracle.
- [_record_ice_array_insert_1.py](_record_ice_array_insert_1.py) — Record Spark 4.1.2's answers for ICE-ARRAY-INSERT-1 — inserts into array columns.
- [_record_ice_avro_name_1_oracle.py](_record_ice_avro_name_1_oracle.py) — Record or re-check the ICE-AVRO-NAME-1 Spark oracle cells on live PySpark 4.1.2.
- [_record_ice_evo_dml_1.py](_record_ice_evo_dml_1.py) — Records the ICE-EVO-DML-1 Spark oracle (DML after ADD / RENAME COLUMN).
- [_record_ice_list_null_1.py](_record_ice_list_null_1.py) — Record Spark 4.1.2's answers for ICE-LIST-NULL-1: DELETE and UPDATE with IS NULL.
- [_record_ice_meta_delete_1.py](_record_ice_meta_delete_1.py) — Record Spark 4.1.2's answers for ICE-META-DELETE-1 — DELETE that covers whole data files. Raises `RuntimeError` when its SparkContext's master is not `local[1]`, so it never records or checks on a borrowed session.
- [_record_ice_overwrite_mode_1_oracle.py](_record_ice_overwrite_mode_1_oracle.py), [_transform](_record_ice_overwrite_mode_1_transform.py) — Record or re-check ICE-OVERWRITE-MODE-1's Spark cells, the oracle and the transform specs.
- [_record_ice_rowid_order_1.py](_record_ice_rowid_order_1.py) — Record Spark 4.1.2's answers for ICE-ROWID-ORDER-1: v3 row-id assignment order.
- [_record_ice_rtas_byname_1_oracle.py](_record_ice_rtas_byname_1_oracle.py) — Record or re-check the ICE-RTAS-BYNAME-1 Spark oracle cells on live PySpark 4.1.2.
- [_record_ice_session_write_conf_1_oracle.py](_record_ice_session_write_conf_1_oracle.py), [_paths](_record_ice_session_write_conf_1_paths.py), [_rounds](_record_ice_session_write_conf_1_rounds.py) — Record ICE-SESSION-WRITE-CONF-1's Spark cells: oracle, paths (QS/QZ/QR), rounds 3 and 4.
- [_record_ice_sorted_insert_1_oracle.py](_record_ice_sorted_insert_1_oracle.py) — Record the ICE-SORTED-INSERT-1 Spark oracle — per-file sortedness truth JSON.
- [_record_ice_sorted_insert_2_oracle.py](_record_ice_sorted_insert_2_oracle.py) — Record the ICE-SORTED-INSERT-2 Spark oracle — rewrite, binpack and NaN sort cells.
- [_record_ice_struct_pairing_1.py](_record_ice_struct_pairing_1.py) — Record the ICE-STRUCT-PAIRING-1 door x shape matrix on Spark 4.1.2 or on a RePark module.
- [_record_ice_struct_pairing_1_exception.py](_record_ice_struct_pairing_1_exception.py) — Records the ICE-STRUCT-PAIRING-1 exception round on Spark.
- [_record_ice_struct_pairing_1_round3.py](_record_ice_struct_pairing_1_round3.py) — Record the ICE-STRUCT-PAIRING-1 build-round-3 cells on Spark 4.1.2 or on a RePark module.
- [_record_ice_wap_branch_1_oracle.py](_record_ice_wap_branch_1_oracle.py) — Record or re-check the ICE-WAP-BRANCH-1 Spark oracle cells on live PySpark 4.1.2.
- [_record_ice_write_options_1_oracle.py](_record_ice_write_options_1_oracle.py) — Record the Spark oracle for ICE-WRITE-OPTIONS-1 (DataFrame write options).
- [_record_ice_write_options_2_oracle.py](_record_ice_write_options_2_oracle.py) — Follow-up Spark probes for ICE-WRITE-OPTIONS-1 (appends cells P2-* to the fixture).
- [_record_ice_write_options_3_oracle.py](_record_ice_write_options_3_oracle.py) — Snapshot-property collision cells for ICE-WRITE-OPTIONS-1 (appends COLL-* to the fixture).
- [_record_ice_write_options_rp_1.py](_record_ice_write_options_rp_1.py) — Record Spark 4.1.2's answers for ICE-WRITE-OPTIONS-RP-1 — caller summary on replace commits.
- [_merge_source_once_cases.py](_merge_source_once_cases.py) — the source-once corpus: MERGE statements over a source read through LIMIT, ties, order-dependent aggregates, clocks, SQL and DataFrame view replacements and a NaN-keyed group, with their set-up steps and the `judge` that scores one run.
- [_record_merge_differential_goldens.py](_record_merge_differential_goldens.py) — Record mode for the MERGE INTO differential corpus — re-derive Spark halves from live Iceberg.
- [_record_merge_source_once.py](_record_merge_source_once.py) — Record mode for the source-once corpus: runs each case 20 times on Spark 4.1.2 in merge-on-read, ANSI on and off, and writes `merge_source_once_spark.json`; named cases re-record only into an existing file.
- [_record_partition_value_goldens.py](_record_partition_value_goldens.py) — Record mode for the V-4 partition-value corpus — re-derive every Spark half from live Iceberg.
- [_record_write_body_carriers_1_main.py](_record_write_body_carriers_1_main.py) — Record main's answers for CTAS statements whose body is a write, and the wrappers.
- [_record_write_body_carriers_1_spark.py](_record_write_body_carriers_1_spark.py) — Record live Spark 4.1.2 answers for CTAS statements whose body is a write.
- [cast_overflow_insert_1_spark_oracle.json](cast_overflow_insert_1_spark_oracle.json) — Spark oracle, 98 cells.
- [ice_avro_name_1_spark_oracle.json](ice_avro_name_1_spark_oracle.json) — Spark oracle (20 cells) read by `test_ice_avro_name_1.py`; re-derived by `_record_ice_avro_name_1_oracle.py`.
- [ice_merge_append_1_truth.json](ice_merge_append_1_truth.json) — Recorded truth read by `test_ice_merge_append_1.py`.
- [ice_meta_delete_1_spark_oracle.json](ice_meta_delete_1_spark_oracle.json) — Spark oracle (72 cells) read by `test_ice_meta_delete_1.py`; re-derived by `_record_ice_meta_delete_1.py`.
- [ice_overwrite_mode_1_spark_oracle.json](ice_overwrite_mode_1_spark_oracle.json) — Spark oracle (96 cells) read by `test_ice_overwrite_mode_1.py`; re-derived by `_record_ice_overwrite_mode_1_oracle.py`.
- [ice_overwrite_mode_1_transform_spark_oracle.json](ice_overwrite_mode_1_transform_spark_oracle.json) — Spark oracle (16 cells) read by `test_ice_overwrite_mode_1_transform.py`; re-derived by `_record_ice_overwrite_mode_1_transform.py`.
- [ice_rtas_byname_1_spark_oracle.json](ice_rtas_byname_1_spark_oracle.json) — Spark oracle read by `test_ice_rtas_byname_1.py`; re-derived by `_record_ice_rtas_byname_1_oracle.py`.
- [ice_session_write_conf_1_spark_oracle.json](ice_session_write_conf_1_spark_oracle.json) — Spark oracle (106 cells) read by `test_ice_session_write_conf_1.py`, `test_ice_session_write_conf_1_paths.py`; re-derived by `_record_ice_session_write_conf_1_oracle.py`.
- [ice_sorted_insert_1_spark_oracle.json](ice_sorted_insert_1_spark_oracle.json) — Spark oracle (8 cells) read by `test_ice_sorted_insert_1.py`; re-derived by `_record_ice_sorted_insert_1_oracle.py`.
- [ice_sorted_insert_2_spark_oracle.json](ice_sorted_insert_2_spark_oracle.json) — Spark oracle (15 cells) read by `test_ice_sorted_insert_2.py`; re-derived by `_record_ice_sorted_insert_2_oracle.py`.
- [ice_struct_pairing_1_main.json](ice_struct_pairing_1_main.json) — RePark recording read by the three `test_ice_struct_pairing_1*.py` files; re-derived by `_record_ice_struct_pairing_1.py` and its round-3 twin.
- [ice_struct_pairing_1_spark_oracle.json](ice_struct_pairing_1_spark_oracle.json) — Spark oracle read by the three `test_ice_struct_pairing_1*.py` files; re-derived by `_record_ice_struct_pairing_1.py` and its round-3 twin.
- [ice_wap_branch_1_spark_oracle.json](ice_wap_branch_1_spark_oracle.json) — Spark oracle (27 cells) read by `test_ice_wap_branch_1.py`; re-derived by `_record_ice_wap_branch_1_oracle.py`.
- [ice_write_df_1_spark_oracle.json](ice_write_df_1_spark_oracle.json) — The U7 writer oracle: recorded scoreboard observations and each probe shape's measured error or state; read by the `test_ice_write_df_*.py` files and `test_io_bucket_cluster_1.py`.
- [ice_write_options_1_spark_oracle.json](ice_write_options_1_spark_oracle.json) — Spark oracle (52 cells) read by `test_ice_write_options_1.py`; re-derived by the three `_record_ice_write_options_*_oracle.py` recorders.
- [merge_source_once_spark.json](merge_source_once_spark.json) — Spark 4.1.2 answers for the source-once cases read by `test_merge_source_once.py`: each case under ANSI on and off with its SQL and 20 run verdicts; re-derived by `_record_merge_source_once.py`.
- [u8_write_sql_spark_oracle.json](u8_write_sql_spark_oracle.json), [u8_write_sql_nested_spark_oracle.json](u8_write_sql_nested_spark_oracle.json) — Spark oracles read by `test_ice_write_sql_1.py`.

## Path expressions

The move put every file here one level down; these files had a path expression repointed and no other line changed. (a) names its own or a sibling's new path in a docstring or recorded string; (b) puts the tests root on `sys.path` for its root-helper import when run as a script; (c) repository-relative anchors gain one level (`parents[N]` to `parents[N+1]`).

| file | change |
|---|---|
| `_record_dml_subquery_goldens.py`, `test_dml_subquery_parity.py`, `test_merge_differential_parity.py`, `test_partition_value_audit.py` | (a). |
| `_record_ice_append_storm_1.py`, `_record_ice_array_insert_1.py`, `_record_ice_evo_dml_1.py`, `_record_ice_list_null_1.py`, `_record_ice_rowid_order_1.py`, `_record_ice_write_options_rp_1.py` | (b); (c). |
| `_record_ice_avro_name_1_oracle.py`, `_record_ice_overwrite_mode_1_oracle.py`, `_record_ice_overwrite_mode_1_transform.py`, `_record_ice_rtas_byname_1_oracle.py`, `_record_ice_session_write_conf_1_oracle.py`, `_record_ice_wap_branch_1_oracle.py`, `_record_ice_write_options_1_oracle.py`, `_record_ice_write_options_2_oracle.py`, `_record_ice_write_options_3_oracle.py`, `_record_merge_differential_goldens.py`, `_record_partition_value_goldens.py` | (a); (b). |
| `_record_ice_meta_delete_1.py`, `_record_ice_sorted_insert_2_oracle.py`, `_record_ice_struct_pairing_1.py` | (b). |
| `_record_ice_sorted_insert_1_oracle.py` | (a); reads the root `fixtures/` one level up. |
| `_record_write_body_carriers_1_main.py` | (a); (c). |
| `_record_write_body_carriers_1_spark.py` | (a); (b); (c). |
| `test_ice_dyn_overwrite_1.py`, `test_ice_dyn_overwrite_1_by_name.py`, `test_ice_occ_scoped_1.py`, `test_ice_rowid_order_1.py`, `test_ice_spark_table_1.py`, `test_ice_v3_write_default_1.py`, `test_ice_write_options_1.py`, `test_ice_write_options_rp_1.py` | (c). |
| `test_ice_sorted_insert_1.py` | reads the root `fixtures/` one level up. |
| `test_io_bucket_cluster_1.py` | reads the root `facade_reader_writer_oracle.json` one level up. |

## PARITY-LIVE-RERECORD-1 (2026-10-20)

`parity-live` nightly red on `test_live_oracle_fixture_reproduces`, with
`meta-delete cells checked=72 drift=52`: first run `38529013387` (2026-10-14, main
`d96028ee`), last run `39387205143` (2026-10-20, main `085d77e8`). Rows agreed;
counts differed.

**Cause.** Nightly runs `pytest python/repark/tests` in one process,
and every PySpark session shares the first live module's SparkContext.
`getOrCreate` keeps that context's master. Test called recorder's `main` in-process,
so recorder's `local[1]` request ignored. On `local[2]`, three-row seed
`VALUES` writes two files; fixture on `local[1]` (2026-09-19),
has one; later `total-data-files`/`deleted-data-files` one higher.
Until `d96028ee`, first PySpark context was
`test_applyinpandas_oracle.py` at `local[1]`; borrowed context matched.
`d96028ee` (ICE-SPARK-CROSS-READ-1, U-10) added `test_acceptance_cross_read_local.py`
sorts before it, builds `local[2]` Iceberg session. Now first
context is `local[2]`.

2026-10-20, live env, zulu-17:

- test alone: green, recorder master `local[1]`;
- `parity/test_acceptance_cross_read_local.py` then this test: red, recorder
  master `local[2]`, `drift=52`, first `all_rows_nopred_v2_cow` (fixture 2 files,
  live 3);
- `io/test_applyinpandas_oracle.py`, cross-read module, then this test: green,
  master `local[1]`, `drift=0`.

**Fix.** Test runs recorder as script in fresh interpreter, always
owns `local[1]` context; recorder raises on other masters. Comparison
covers every recorded key, counts included. Fixture unchanged:
Spark unchanged.

## ICE-RESOURCE-BOUND-1 (U-11, 2026-10-26)

- `test_ice_resource_bound_1.py` — v2/v3: ordered `writeTo(...).option(...).append()` refuses at 32 MiB, commits at 128 MiB; MoR MERGE at 100 % (key 0.002, 2 GiB) refuses; default commits; changelog `LIMIT 10` collect, `count(id)` to_arrow refuse at 32 MiB, answer at 2 GiB. Invalid values refuse at build (key named); runtime `conf.set` refuses. 4x/16x cells (4M/16M rows) only with `REPARK_RESOURCE_BOUND_SCALE=1` (`resource-bound-scale.yml`). Cost probe: `task/wo/ice-resource-bound-1/probe_cost.py` (`docs/perf/resource-bound-2026-10-26.md`), base vs head.

## Pointers

- Up: [../map.md](../map.md)
