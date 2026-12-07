# map — repark-sql/tests/ansi

## Purpose

The ANSI-door integration binary: one module per former `tests/*.rs` file, a test's name is
`<module>::<name>`. Every module here reaches the native door alone; a file that also needs
`repark_spark` or `repark_ta` lives in [../cross_door/](../cross_door/map.md), so a change to
those crates does not relink this binary. See [../map.md](../map.md).

## Contents

- `main.rs` — one `mod` line per module: `alter_column_move`, `alter_map_key`, `alter_nested_column`, `ansi_door_float_agg`, `ansi_door_join_null_keys`, `ansi_door_map_column`, `ansi_door_string_literals`, `ansi_door_u9_types`, `ansi_door_values`, `ansi_door_window_frames`, `ansi_explain_dml_write`, `ansi_meta_delete`, `ansi_ntz_wall_cast`, `ansi_store_kernel_registry`, `ansi_subquery_where_identity`, `ansi_update_cast`, `ansi_write_defaults`, `ctas_nullable`, `declared_sorted_tighten`, `enc_1`, `introspection`, `native_door_delete_format`, `parser_productions`, `session_wiring`.

- [native_door_delete_format.rs](native_door_delete_format.rs) — **NATIVE-DOOR-DELETE-FORMAT-1 (2026-10-29, closes its card, cites RP-61 C-017):** the native door runs five DML and MERGE shapes on inherited Avro/ORC and explicit-Parquet-delete-format-over-Avro tables; each checks one live position-delete file (format, record count) and the survivors in the same and a fresh native session (`native_dml_and_merge_on_inherited_avro_write_and_read_back_an_avro_delete` and its ORC and explicit-Parquet siblings).

- `ansi_door_u9_types.rs` — **WO U9-TYPES-1 (2026-09-25):** the native door's row for the Spark door's new type spellings: `TIMESTAMP_LTZ` in a column definition refuses `Unsupported SQL type TIMESTAMP_LTZ` and creates nothing; the empty map is `MAP(ARRAY[], ARRAY[])` here and Spark's `MAP()` refuses.

- `ansi_meta_delete.rs` — **ICE-META-DELETE-1 (2026-09-19):** the native door's end of Spark's metadata delete. A whole-file `DELETE` removes the file in ONE `delete` snapshot, no delete file, both modes; a no-match commits the empty `delete` snapshot; a partial `DELETE` writes a position delete; `DELETE FROM t` empties the table; and the case pins: an UNQUOTED wrong-cased column folds (the planner lower-cases it), a QUOTED one refuses and touches no file. `ident` is associated (`unused_self`, `--all-targets`, 2026-09-20). **ICE-META-DELETE-1 step 6:** citations live here, not the source: the comment ban covers doc comments too.

- `alter_nested_column.rs` — **ICE-NESTED-EVO-1 (2026-09-17):**
  `nested_add_rename_and_drop_on_the_ansi_door` pins the nested DDL end to end: `CREATE TABLE … (s
  STRUCT<a INT, b VARCHAR>)`, `ADD COLUMN s.c BIGINT`, `RENAME COLUMN s.a TO a2`, `DROP COLUMN s.b`
  leave `s struct<a2 int, c bigint>`, and `ADD COLUMN s.r INT NOT NULL` refuses.

- `alter_column_move.rs` — **ICE-COLUMN-REORDER-1 (2026-09-17, round 2 Q-20b-5):**
  `alter_column_move_reorders_and_noop_writes_no_metadata` pins the ANSI-door move
  (reorder, no-op commits nothing (R-001), unknown and dotted `AFTER` refuse Spark-style).

- `alter_map_key.rs` — **MAP-KEY-ALTER-1 (2026-11-03):** the ANSI door refuses map-key drop, rename or add in Spark's text; a key-child move no-ops unless after itself.

- `ansi_door_string_literals.rs` — **SQP-1 control (C-006):** the native/ANSI door keeps generic literal semantics (backslash literal, `\'` does not lex, raw strings refuse) — Spark-only (ADR-0002).

- `parser_productions.rs` — pins stock-parser support and productions still needing pre-parse recognition (`ALTER … SET PROPERTIES`, `ALTER … EXECUTE`, `FOR … AS OF`).

- `ansi_write_defaults.rs` — **ICE-V3-WRITE-DEFAULT-1 (2026-09-17):** ANSI-door `INSERT` with a
  column list fills an omitted `write_default` column via the shared `insert_defaults` step, and a
  missing required column refuses with the same nullability text as the Spark door.
  **Round 5 (2026-09-17, run 21b, ruling Q-21b-3):** the ANSI door's PARTITION arms too — `INSERT
  OVERWRITE t (cols) PARTITION (k)` and `… (cols) PARTITION (k = v)` fill an omitted defaulted
  column rather than NULL (dynamic, the V3-03b silent-wrong) or refusing `NOT_ENOUGH_DATA_COLUMNS`
  (static). Round 5, ruling Q-21b-4: `DEFAULT` as a value on the ANSI PARTITION overwrite fills (the
  ANSI router runs the marker pass before dispatch; whole-table overwrite stays the Q9 refusal, row
  DML-1).
  **Round 2 (2026-09-18, run 21b, ruling Q-21b-9):** `DEFAULT` in the outer SELECT of a
  WITH-carrying INSERT query refuses `UNRESOLVED_COLUMN` 42703 on `INSERT INTO` and the PARTITION
  overwrite arm, as Spark 4.1.2 does, and writes nothing. Branch pins (AT-10): a static partition
  value wins over that column's own write-default (table `q`, partitioned on the defaulted `c`); a
  listed static column refuses `STATIC_PARTITION_COLUMN_IN_INSERT_COLUMN_LIST`; arity and
  duplicate-name refusals write nothing.
  **IPI-51 PR9 (2026-09-21):** short positional `VALUES` refuses
  `INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS` / `21S01` with backticked
  table, table-column and synthetic `col1`/`col2` params and writes nothing; correct-arity
  VALUES and named-list fills still succeed, and SELECT-short / wide / mixed / overwrite /
  missing-table shapes lack it.

- `ansi_update_cast.rs` — **IPI-51 PR10 (2026-09-22):** the ANSI door's
  `W-UPDATE-TYPE-ERR` pins over `ice.sales.t (id BIGINT, data STRING)`: a string literal
  into BIGINT stamps `[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]`/`KD000`,
  backticked column and `"STRING"`/`"BIGINT"`; numeric and string-to-string UPDATE
  statements succeed; a missing table keeps its error.
  pins: ipi-51/W-UPDATE-TYPE-ERR

- `ansi_store_kernel_registry.rs` — **ICE-STRUCT-PAIRING-1 build round 2 (2026-10-14), parity
  row R-013:** at session build the ANSI door resolves every name of
  `store_cast::BY_NAME_STORE_KERNELS` and `store_cast::NS_WALL_KERNEL_NAMES`; each table
  entry names its kernel, and the wall names equal `repark-functions`' constants. The
  Spark door's twin is `repark-spark/tests/store_kernel_registry.rs`.

- `ansi_subquery_where_identity.rs` — **REPARK-SQL-UPDATE-SUBQUERY-WHERE-1 (2026-10-16, owner ruling
  106 (a)):** the ANSI door answers its five identity forms with Spark 4.1.2's rows: `UPDATE … WHERE
  id IN (SELECT …)` and `DELETE … WHERE id IN (SELECT …)`, a correlated `EXISTS`, `id NOT IN (SELECT
  …)` and a match-nothing `EXISTS`. The router passes the identity exemption to the shared G3-E8
  refusal; these five refuse without it. Green on main and head.

- `ansi_explain_dml_write.rs` — **EXPLAIN-DML-WRITE-1 (2026-10-21, rulings 138, 140 to 142):**
  the ANSI door's twin of the wrapper pins, seeded as `ansi_subquery_where_identity.rs`,
  each seed guarded by an `IcebergTableScan` check (106 P2 finding VF-1).
  `the_ansi_door_refuses_an_explain_analyze_of_a_write` and
  `the_ansi_door_refuses_a_prepared_write_and_leaves_nothing_to_execute`: `DELETE`, `UPDATE`,
  `INSERT`, `MERGE`, plain and `IN (SELECT …)`, plus `VERBOSE`, `PREPARE` around
  `EXPLAIN ANALYZE` and a parameterised `PREPARE`, each refuse with the wrapper's ruled text,
  `EXECUTE p` finds nothing, rows and snapshots hold. On main each ran.
  `the_ansi_door_still_answers_a_prepared_query_and_a_plain_explain` is the control.
  **Fix round 1 (2026-10-21, verifier S1-1):** `the_ansi_door_refuses_every_spelling_of_a_wrapped_write`:
  trailing `;`, leading `--` comment line and lower case under both wrappers; reds if
  a trailing `;` skips the refusal.

- `ansi_ntz_wall_cast.rs` — **WO NTZ-1 verifier fold (2026-09-28):** the ANSI door resolves the NTZ
  wall-cast UDF UPDATE/MERGE wrap sites emit: UPDATE and MERGE into a naive `TIMESTAMP(6)` column
  store the walls (matched, unmatched, inserted rows) and the column stays naive; both pins red
  without `on_session_built` registration (`UNRESOLVED_ROUTINE`).
  **WO NTZ-STORE-DOORS-1 (2026-09-28):** `ansi_merge_into_an_instant_column_keeps_the_utc_reading`
  pins ANSI-door MERGE UPDATE and INSERT of a naive wall into a `TIMESTAMP(6) WITH TIME ZONE` column
  at the UTC reading, green before and after the store-cast change.

- `declared_sorted_tighten.rs` — ANSI CREATE, VIEW and SELECT INTO refuse tightened plans
  before publication; derived expressions, subqueries, cached views, default-catalog names
  and lazy view hops are covered, while nullable projections and ordinary CTAS stay allowed.
  EAGER-BUDGET-1 step 2 (2026-09-13): the cache-materialize call site passes `None` for
  `max_total_bytes`; the pinned refusal is unchanged.

- `ctas_nullable.rs` — **CUTOVER-SCHEMA-1 (2026-09-04):** CTAS over a non-null parquet read
  commits every Iceberg field optional and reads every Arrow field nullable, Spark-equal;
  the tighten-derived refusal still fires on a genuinely non-nullable source.

- `session_wiring.rs` — the door's REACHABILITY: `AnsiDialect` installed on a real `ReparkSession`
  through `ReparkSessionBuilder::with_sql_dialect`, driving schema DDL, CTAS, INSERT and a typed
  read through `session.sql`, plus a refusal that must survive the session boundary. It lives out
  here because "reachable through a session" is what a unit test calling `AnsiDialect.execute(...)`
  on a bare `SessionContext` cannot show (`surfaces::SQL_DIALECT_SEAM`). **A11:**
  `ansi_column_def_nanosecond_timestamp_shapes_refuse` — native ANSI column-def `CREATE TABLE`
  refuses nanosecond-precision timestamps at DDL time (bare `TIMESTAMP`, `TIMESTAMP(9)`,
  WITH/WITHOUT TIME ZONE twins; needle = column + precision 9 + `TIMESTAMP(6)`). Positive control:
  `ansi_column_def_timestamp_6_create_is_unchanged`. Spark-door `TIMESTAMP` → Iceberg `timestamptz`
  is documented, not changed. CTAS / ALTER stay out of this unit.

- `introspection.rs` — `SHOW TABLES` / `DESCRIBE` / `information_schema` delegate through a configured session. RP-5: fork `table_names` lists catalog entries only (F-8 / R169); mutation — make `SHOW TABLES` expect a `$snapshots` twin and the pin reds.
  Metadata tables stay queryable but hidden from enumeration (RP-5
  F-8: fork `table_names`, no engine shim). The
  time-travel test checks cleanup of both `__repark_ansi_tt_*` and `__repark_tt_*` names.

- `ansi_door_map_column.rs` — **MAP-COLUMN-PANIC-NATIVE-DOOR-1 (2026-10-21, commit 4):** the ANSI door answers `map(<key>, <column>)`: `SELECT map('a', id) AS m FROM range(1)` answers one row (`{a: 0}`; the collect runs on a spawned task, so a panic fails instead of aborting), a two-pair `map('a', id, 'b', id + 1)` over three rows answers its three maps, and a constant map keeps DataFusion's constructor. Two of the three are red on the head without the rule push in `AnsiDialect` (the panic and the same-length error).

- `ansi_door_values.rs` — ANSI-door-only value pins. Standard SQL is the oracle (ruling:
  correctness, not Spark parity). Rows on a native `AnsiDialect` session, Arrow path, value AND
  type: CAST overflow raises, integer `/` truncates, integer `/ 0` raises, `SUM` skips NULLs,
  default `ORDER BY ASC` is `NULLS LAST`, implicit string→number coercion refuses, **F-Y10-1** INT
  `+` overflow raises (`ansi_door_int32_add_overflow_raises`) and untyped `1 + 1` / `2147483647 + 1`
  stay Int64; unaliased `x + 1` keeps the BinaryExpr name. Helpers do **not** call
  `install_integer_overflow` (session build must). Does **not** edit `timestamp_cast_ansi_door.rs`
  or `session_timezone_ansi_door.rs`. Identifier case folding is registry ID-1 (cited, not
  duplicated). Cargo wires this file as its own integration-test binary — this crate has no
  `tests/mod.rs`.

- `ansi_door_join_null_keys.rs` — Native-profile NULL-key join
  pin (INNER / LEFT / LEFT SEMI / LEFT ANTI). G11: standard-SQL 3VL (`NULL = NULL` is
  unknown). Spark 4.1.2 agrees (G4 corpus); documented, not a parity claim. Matrix cite:
  `ansi_door_null_keys_never_match_inner_left_semi_anti`.

- `ansi_door_window_frames.rs` — Native-profile ROWS/RANGE frame-value pins. Numeric frames document
  agreement with G5; unit-less `RANGE 1 PRECEDING` over DATE is DF-native **months** (Spark reads
  **days**). Matrix cite: `ansi_door_rows_and_range_frame_values`.

- `ansi_door_float_agg.rs` — Native-profile float-aggregation pins — `f64::to_bits` `sum`/`avg` at
  `target_partitions` 1/2/8 over the catastrophic-cancellation fixture, plus stability and the p=8
  spread disclosure. Matrix cite: `ansi_door_sum_f64_bits_at_target_partitions_1`.

- `enc_1.rs` — **ENC-1 round 3 (2026-10-09):** the ANSI door's twin of the Spark `enc_1.rs` battery,
  15 pins over v2 tables (the refusal is version-independent; v3 lives on the Spark door): INSERT
  VALUES/SELECT, INSERT OVERWRITE PARTITION, CTAS with the key (no table left), CREATE OR REPLACE
  without the key onto a keyed table, MERGE, UPDATE, DELETE (predicate and whole), TRUNCATE,
  ALTER-added key, the empty value, lookalike and no-key controls, and CREATE-plus-SELECT running.
  Every refusal pins `UnsupportedOperationException` with RePark's one-sentence text and unchanged
  snapshots, live files and warehouse objects. Fold 1 (2026-10-09): the text assertion is exact, not
  a set of needles.

## Pointers

- Up: [../map.md](../map.md)
