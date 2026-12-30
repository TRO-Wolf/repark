# map — repark-sql/tests/cross_door

## Purpose

The cross-door integration binary: former `tests/*.rs` files that also drive the Spark
door or the TA kernels (`repark_spark`, `repark_ta`), one module per file; a test's name is
`<module>::<name>`. The shared helper `setop_reorder_common/` is a `main.rs` module; its
four users write `use crate::setop_reorder_common;`. `staged_publish_faults/`
reaches into its one user via `super::`, so it sits under `staged_publish_cleanup/` as
that module's child. See [../map.md](../map.md).

## Contents

- `main.rs` — one `mod` per module: `ansi_nested_ddl_oracle`, `ansi_update_subquery_refusal`, `cross_door`, `cross_door_int_overflow`, `empty_dml_shared_guard`, `eqdel_dropped_key_door`, `ice_tsns_type_planner_1_lattice`, `idless_toplevel_door`, `map_struct_key_subscript`, `map_struct_key_subscript_2`, `null_placement_door`, `session_timestamp_type_ansi_door`, `session_timezone_ansi_door`, `setop_reorder_common`, `signed_zero_dml`, `staged_publish_cleanup`, `struct_setop_recursive_kind`, `struct_setop_reorder_refusal`, `struct_setop_reorder_refusal_delta2`, `struct_setop_type_family_1`, `ta_toll`, `timestamp_cast_ansi_door`, `write_door_native`.

- [struct_setop_reorder_refusal.rs](struct_setop_reorder_refusal.rs), [setop_reorder_common/](setop_reorder_common/map.md), [struct_setop_reorder_refusal_delta2.rs](struct_setop_reorder_refusal_delta2.rs), [struct_setop_type_family_1.rs](struct_setop_type_family_1.rs) — **STRUCT-SETOP-REORDER-REFUSAL-1:** the domain-table suite, ANSI/DataFusion/Spark on v2-cow (reordered operands refuse, controls answer, refusals persist nothing): four tests, shared harness (module-level `dead_code` allow: subset use per target).
  Delta #2, native+ANSI read/insert: NULL-first unions, views, PREPARE, recursive CTE, row 12 (`STRUCT-SETOP-USER-CAST-OVERREFUSAL-1`), join-cast control, `STRUCT-USER-CAST-POSITIONAL-1_divergence`.
  Item #5: `INTERSECT ALL` / `EXCEPT ALL` join refusals; **STRUCT-SETOP-TYPE-FAMILY-1:** the native `arrow_cast` pairs and recursive row, both forms. F-4: [struct_setop_recursive_kind.rs](struct_setop_recursive_kind.rs) (recursive `LargeListView`).

- [signed_zero_dml.rs](signed_zero_dml.rs) — **SIGNED-ZERO-NORMALIZE-1:** P3/D1, Spark and DataFusion doors × three kinds: float-zero `DELETE` (five forms), `UPDATE`, `INSERT … SELECT`, CTAS, MERGE touch both zeros.

- [empty_dml_shared_guard.rs](empty_dml_shared_guard.rs) — **EMPTY-DML-SHARED-GUARD-1:** the Step 0.3 empty-DML table on the ANSI, DataFusion and Spark doors over v2-cow, v2-mor and v3: rows, snapshot, files, v3 lineage, the `count` report; `RESIDUES` lists the cells outside the clause.

- [map_struct_key_subscript.rs](map_struct_key_subscript.rs) and [map_struct_key_subscript_2.rs](map_struct_key_subscript_2.rs) — **MAP-STRUCT-KEY-SUBSCRIPT-1 (AUD-016; rounds 1 to 4):** struct-key subscripts on each door against Spark 4.1.2: 29 tests first file, 9 second (signed zero and NaN, session zone, element casts, ANSI gate).

- `write_door_native.rs` — **WRITE-SPINE-1 step 2:** pins 1-4 and the WS2-20 pin: `every_value_writing_door_passes_the_stage`, `a_missing_kernel_refuses_on_every_routed_door`, `the_sink_guard_never_fires_on_a_routed_door`, `a_plain_update_from_add_months_stores_session_midnight` and `a_partition_overwrite_guards_an_integer_overflow_at_plan_time`.

- `write_door_native.rs` — **WRITE-SPINE-1 step 2:** the two by-name resolution pins: `a_by_name_column_that_differs_only_in_case_resolves_to_its_target` (case-insensitive `resolve_target` fallback, mutant C2) and `a_by_name_frame_in_another_order_resolves_by_name_not_position` (by-name order, mutant C7); both drive `conform_table_frame` on a New York Spark session.

- [eqdel_dropped_key_door.rs](eqdel_dropped_key_door.rs) — **RP-62-EQDEL-REPIN-1 (F-EQDEL-DROPPED-KEY-1 at fork `935cc55c`):** the dropped equality-delete key through both doors. Parquet survivors read back in same and fresh sessions on both doors (`a_dropped_equality_delete_key_on_parquet_data_reads_back_the_survivors`, `a_dropped_and_re_added_equality_delete_key_on_parquet_data_reads_back_the_survivors`; red at `56aa8913`); Avro and ORC accept the survivors or a `DataInvalid` refusal (`..._on_avro_data_is_loud_or_correct`, `..._on_orc_data_is_loud_or_correct`).

- [idless_toplevel_door.rs](idless_toplevel_door.rs) — **RP-65-IDLESS-REPIN-1 (fork `66901f02`):** an id-less arrow-written Parquet file admitted via `add_files`, mapping unset, through the Spark door and an adopted native session: the string/binary pair's reads, answered filters and refusals (`IN` names `=`), the loud narrowed decimal, mapped reads. Red at `56ff5545` except the reordered same-type mapping control.

- [staged_publish_cleanup.rs](staged_publish_cleanup.rs) — **STAGED-PUBLISH-CLEANUP-1:** the native door's staged publishes (`pins: staged-publish-cleanup-1/C-001`). CORPUS-CHECKER-REPAIR-1: all 39 rows; helpers [staged_publish_faults/](staged_publish_cleanup/staged_publish_faults/map.md).

- [write_door_native.rs](write_door_native.rs) — **WRITE-SPINE-1 step 3a (ruling C-009):** the doors no Python spelling runs, one test each, ANSI session, memory catalog, table partitioned by `k`: D15 `INSERT` under a session write conf, D16 `INSERT OVERWRITE … PARTITION (k = 0)`, D17 `CREATE TABLE … AS`, D18 `repark_iceberg::append`, D19 a two-arm `MERGE`, D20 `UPDATE` and `DELETE`, each reads the rows back. `_write_spine_1_doors.RUST_TESTS` names these functions; the Python enumeration test checks each exists here.

- `ansi_nested_ddl_oracle.rs` — **ICE-NESTED-EVO-1 (run 22b):** the ANSI door's twin of every recorded nested DDL cell, reading Spark's answers from
  `python/repark-parity/fixtures/torture/data/ice_nested_evo_1/oracle.json`. The `cells` replay
  (inserts skipped, CREATE cells first: the recording's keys sort that way) compares every read's
  column names and types and every `DESCRIBE`'s types; the `schema_cells` replay compares the
  metadata file's current schema (field ids, order, `required`, `doc`) and the refusal (exception
  class and Spark's text up to `SQLSTATE`). Spark's statements run verbatim except `sc.ns.` →
  `ice.ns.`, no `USING iceberg`, and `TBLPROPERTIES ('format-version'='N')` → `WITH (format_version
  = 'N')`. v2 runs on the native ANSI session, v3 on a Spark-extended session through
  `sql_with(AnsiDialect)` (the only carrier of the v3 opt-in). The two double-quoted cells (`TO
  "x.y"`, `s."x.y"`) are string literals in Spark and refuse there; here `"x.y"` is a delimited
  identifier, so their twin is Spark's backtick cell (`rename_dotted`, `add_dotted_leaf`,
  Q-22b-NEST-3). Red before: 33 mismatching cells.
  **Round 3 (run 22b):** the three `COMMENT "…"` schema cells replay here too.
  Green here before the V-001 fix (no double-quote refusal), so they pin behaviour,
  not the fix. `ctas_filtering_a_type_keyword_column_answers_spark_rows_on_the_ansi_door`
  replays the two CTAS cells with their inserts and compares Spark's rows. The `map` cell was
  red before V-002 (`map ( 5 AND map ) 0`). The `struct` cell must refuse with sqlparser's STRUCT-literal parse error (IDENT-STRUCT-KW-1), and reports a mismatch the day it answers.

- `ice_tsns_type_planner_1_lattice.rs` — **ICE-TSNS-TYPE-PLANNER-1 step 1:** planner and lattice pins on a Spark-door and an `AnsiDialect` session over one four-column batch: `written_type_names_plan_to_the_spark_types_on_both_doors`, `mixed_unit_positions_take_the_finest_unit_on_both_doors`, `join_keys_share_the_finest_unit_in_the_optimized_plan`, `equal_units_plan_no_cast_on_both_doors`, `the_ansi_door_plans_timestamp_as_the_wall_and_timestamptz_as_the_instant` (ruling 94), `an_aggregate_zero_takes_the_unit_of_its_array_elements` (M3), `a_union_distinct_over_tagged_fields_takes_the_finest_unit_on_both_doors` (M3), `a_widened_position_equals_its_written_nanosecond_cast_on_both_doors` (H7).

- `ansi_update_subquery_refusal.rs` — **ICE-STRUCT-PAIRING-1 exception round, owner
  rulings 74(a) and 90(a):** the ANSI door's twin of
  `repark-spark/tests/update_subquery_refusal.rs`. CTAS-seeded tables; `UPDATE … SET col = (SELECT
  …)` and the subquery with its own `WHERE`, under `WHERE true`, an `IN` list and no `WHERE`, refuse
  with the ruling 90 text for a flat INT column and a struct column fed reordered and in order, the
  rows unchanged. **Owner ruling 95:** every refused cell holds snapshot id and
  count, metadata location and `metadata/` file names unchanged, read through the session's catalog; `ruling_95_an_update_from_a_subquery_that_matches_no_row_refuses_on_the_ansi_door` adds
  `WHERE false` and `WHERE id BETWEEN 100 AND 200` for both columns (12 cells);
  `ruling_95_the_whole_refused_family_answers_one_text_on_both_doors` runs the 30-cell family on
  this door and a Spark SQL session and holds both text sets, minus the `Error during planning:
  ` prefix, to the one ruling 90 text;
  `ruling_95_the_refusal_names_no_data_deleting_action_on_the_ansi_door` holds the text names
  no data-deleting action.
  **UPDATE-SET-SUBQUERY-WALK-1 (owner rulings 99 (c) and 110):**
  `ruling_99_c_a_scalar_subquery_inside_the_set_expression_refuses_on_the_ansi_door` holds
  `SET v = 1 + (SELECT …)`, `COALESCE((SELECT …), 0)` and `CASE … THEN (SELECT …) END` under
  `WHERE true` to the ruling-90 text, seeded rows unchanged.

- `session_timestamp_type_ansi_door.rs` — **Q10:** ANSI-door cell of
  `spark.sql.timestampType=TIMESTAMP_NTZ` on a Spark-extended session (`sql_with(AnsiDialect)`).
  Literal + CAST agree with the Spark door, value AND Arrow type (naive µs).

- `ta_toll.rs` (Q11) — `TaExtension` on a **native** session, one kernel driven through ANSI-door
  SQL as a window function and compared `f64::to_bits` against the recorded C TA-Lib golden, plus
  the non-literal-period refuse and the "absent until you opt in" row. Needs the `repark-ta` dev-dep
  (feature `datafusion`). The SQL same-OVER fusion pin covers named `OVER w` and inline same-spec
  plans, each with one `WindowAggExec`; an intervening filter between two live windows stacks two.
  Same SQL shapes as `repark-spark`'s `ta_window.rs`.

- `cross_door_int_overflow.rs` — **F-Y10-1 C-003:** INT add overflow raises on both
  doors at default ANSI; Spark wraps under `ansi=false`, ANSI still raises.

- `cross_door.rs` (Q13) — the **two-session** cross-door protocol: a native `AnsiDialect` session
  and a Spark-extended `SparkDialect` session, each over its OWN in-memory catalog, compared on the
  Arrow path (value AND type). Rows: CTAS, INSERT, ALTER (schema evolution + table rename), MERGE,
  time travel, identifier case folding, the single-session legality boundary (pure catalog DDL), the
  session-scope guard rail (why one session cannot do this job), **G-7b decimal128**
  (`cross_door_decimal_add_same_precision_scale_bit_exact`,
  `cross_door_decimal_mul_money_by_quantity_bit_exact`: same SQL through both doors, schema +
  nullability + raw i128 equal; corpus rows `add_same_precision_scale` / `mul_money_by_quantity`),
  **G12 three-valued logic** (`cross_door_tvl_true_and_null_is_null`,
  `cross_door_tvl_case_when_null_predicate`: portable SQL, Boolean/Int32 type + nullability + value
  equal across doors; corpus rows `and_true_null_is_null` / `case_when_null_predicate`; no
  Spark-only `<=>`), and `cross_door_g3e8_refusals_render_identically` (the permanent v1 valve:
  mixed AND/OR, nested, scalar, ANY/ALL, UPDATE NOT IN; IN / NOT IN / EXISTS / correlated IN /
  UPDATE IN execute; the quoted-target input uses backticks since FNP-4B — double quotes are strings
  on the Spark door) plus executed columns `cross_door_g3e8_not_in_delete_executes_identically`,
  `cross_door_g3e8_exists_delete_executes_identically`,
  `cross_door_g3e8_correlated_in_delete_executes_identically`,
  `cross_door_g3e8_update_in_executes_identically`, which compares a
  **rendered refusal string** rather than a result: the G3-E8 valve is implemented twice (no
  door→door product edge), the only pin that can see the two copies drift, including the rendered
  TARGET the per-door message pins cannot. **G11:** six **INTENDED** door-vs-door value divergences
  (correctness, not parity: Spark is not the ANSI oracle): integer `/` (truncate vs float), integer
  `/ 0` (**U5:** both raise; names kept), float `/ 0` (**U5:** IEEE +Inf vs Spark `DIVIDE_BY_ZERO`;
  names kept), decimal `/ 0` (**U5:** both raise; names kept), default `ORDER BY ASC` (NULLS LAST vs
  FIRST), default `ORDER BY DESC` (NULLS FIRST vs LAST). Each row asserts both doors' Arrow outputs
  side by side; the reason is in its doc comment. Needs the `repark-spark` dev-dep: the only
  place either door may name the other; legal because the crate-DAG guard scopes layering to normal
  edges.
  **TYPES-1:** the INSERT / ALTER / case-folding / time-travel setups declare
  `CAST(1 AS BIGINT)` so the chartered literal-width split (Spark `Int32`, ANSI `Int64`)
  does not move these catalog rows.
  **SQL-LITERAL-TYPING-1:** ROWs 1 (CTAS content+schema) and 6 (MERGE
  result) join that spelling: their bodies declare `CAST(... AS BIGINT)` to keep
  testing CTAS/MERGE mechanics, not literal widths.

  Its case-folding row (`cross_door_identifier_case_folding_agrees_unquoted_and_diverges_quoted`)
  is a **declared-divergence test**: it names the registry row it defends:
  [`spark-sql-iceberg-parity.md`](../../../../docs/spark-sql-iceberg-parity.md) §3
  row ID-1, the registry's first declared row (D3), and asserts the refusal *text*
  (`No field named` **and** the quoted `"ID"`: class and identifier, since bare `contains("ID")`
  also matches `INVALID`/`UUID`), so the row stays attributable to identifier resolution. It reds
  if the divergence silently disappears: the registry holds the semantics, the test holds it honest.

- `session_timezone_ansi_door.rs` — the ANSI-door cell of the session-timezone matrix. On ONE
  Spark-extended session at a non-UTC zone, `sql_with(AnsiDialect)` and the Spark door return the
  same calendar fields, value AND Arrow type: a legal single-session row: the DOOR must not change
  the answer (extensions are session-scoped). It also pins the honest negative: an extension-free
  session is stock DataFusion reading the stored zone — a profile property, not a Spark divergence.
  Needs `cross_door.rs`'s `repark-spark` dev-dep: no reverse edge exists, so it can be built only
  here.

- `timestamp_cast_ansi_door.rs` — the ANSI-door cell of the
  `CAST(TIMESTAMP AS <numeric>)` epoch-seconds matrix, built here for
  `session_timezone_ansi_door.rs`'s crate-DAG reason. On ONE Spark-extended session both doors scale a timestamp cast
  to epoch SECONDS, value AND Arrow type, including the negative FRACTIONAL second where Spark
  floors (`-0.5 s → -1`). Its second pin is the honest negative: a bare session still returns the
  raw nanosecond tick (`-1800000000000`), correct for that profile.

- `merge_source_once.rs` — MERGE reads its source once: the ten clause shapes on both doors and in
  both table modes (38 cells, `Star` not on the native door), one clock read per statement, an
  unheld Iceberg source read at one snapshot per pass under a small memory bound, and
  a temp view replaced after an inner view was made, over SQL and DataFrame inner views.

- [merge_source_pinned.rs](merge_source_pinned.rs), [merge_source_roads.rs](merge_source_roads.rs) — MERGE source pins: a commit between passes, a subquery in UPDATE or DELETE, a column list refused on both doors; temp views replaced between passes, a source reading its target, another catalog's source.

- `null_placement_door.rs` — one test, `a_spark_door_session_built_as_a_user_builds_it_places_and_stores_null_as_spark`: a Spark door session built as a user builds it (`SparkDialect` and `SparkExtension`) refuses a sub-key `SET` of the NULL-placement key by name, places NULL first in an ascending sort and last in a descending one, keeps the first two rows of an `INSERT … ORDER BY k LIMIT 2` in that order, and a native ANSI session keeps DataFusion's placement (NULL last).
- [nlj_pool_refusal_door.rs](nlj_pool_refusal_door.rs) — a RIGHT nested-loop join under an 8K pool refuses with one text on both doors.

## Pointers

- Up: [../map.md](../map.md)
