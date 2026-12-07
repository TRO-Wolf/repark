# map — crates/repark-spark/tests/

CC-3 (2026-08-30): comments condensed to one line.

## Purpose

Integration tests of the assembled Spark door: a real `repark_core::ReparkSession` built with `SparkExtension` + `SparkDialect`, exercised end-to-end.

## Contents

- [semantics/](semantics/map.md) — binary `semantics` and its module rows.
- [timestamps/](timestamps/map.md) — binary `timestamps`; its module rows stay below in this map. `../benches/ice_read_perf/pins.rs` stays its own target.
- [writes/](writes/map.md) — binary `writes` and its module rows.
- [session_timezone.rs](timestamps/session_timezone.rs) — live-Spark value and Arrow-type pins for
  extractors (`year`…`second`, plus `date_part`/`datepart`/`extract` and `WHERE` filters —
  DATE-PART-SESSION-ZONE-1), `date_trunc`, `date_format`, DST boundaries, pre-1970 instants, and
  native DataFrame across non-UTC and half-hour zones. DATE/TIME invariants, source instants,
  default-zone fallback, composed DATE/string inputs, date-valued shims, TZ-7/TZ-8 divergences,
  and FNP-11B `[UNSUPPORTED_TIME_TYPE]` TIME refusal are covered.
- [timestamp_cast_seconds.rs](timestamps/timestamp_cast_seconds.rs) — the
  `CAST(TIMESTAMP AS <numeric>)` epoch-seconds class at the **Spark door** and the **native
  DataFrame API**, on real sessions, value AND Arrow type. Nine pins: whole instants either side
  of 1970; the **floor edge both signs** (Spark uses `Math.floorDiv`, so `-0.5 s → -1` and
  `-1.25 s → -2` where truncation toward zero says `0` and `-1` — the only inputs that separate
  the real fix from the plausible one); zone-independence across three zones (a cast reads the
  instant, never a wall clock); a real timestamp COLUMN with its null mask; narrower integer
  targets (`INT`/`SMALLINT`); float and decimal
  targets, which keep the fraction; reverse `CAST(<integer> AS TIMESTAMP)` reads seconds and
  round-trips; its Arrow type is `timestamp[us, tz=UTC]`. `CAST(ts AS DATE)` is TZ-8
  (session-zone Date32), and `CAST(ts AS STRING)` is `Utf8`. Ledger: `../../../task/tz5-cast-seconds-ledger.md`,
  `../../../task/v3-btz4-ledger.md`.
- [session_timestamp_type.rs](timestamps/session_timestamp_type.rs) — **Q10:** Spark-door +
  native DataFrame pins for `spark.sql.timestampType`. Default LTZ type/value,
  NTZ opt-in literals/casts (naive µs, no localization), invalid-value refusal
  naming both tokens, DDL `TIMESTAMP` → Iceberg `timestamp` under NTZ /
  `timestamptz` under LTZ. `to_timestamp` stays LTZ.
- [timestamptz_ns_wall_doors.rs](timestamps/timestamptz_ns_wall_doors.rs) — **ICE-TSTZNS-WALL-1
  (2026-10-10):** the zoned mirror of the file below.
  `every_door_stores_the_instant_insert_stores_in_a_zoned_column`: four walls (one before the
  epoch, New York's gap and overlap) from a `timestamp_ns`, a `TIMESTAMP_NTZ`, a `DATE` and a
  `TIMESTAMP` column go through ten doors (`BY NAME`, `OVERWRITE`, `REPLACE WHERE`, MERGE
  insert and `INSERT *`, MERGE update and `SET *`, `UPDATE` with and without a `WHERE`, a
  `CASE`), copy-on-write and merge-on-read, in UTC, America/New_York, Asia/Kolkata,
  Asia/Kathmandu and Australia/Lord_Howe. Each must store what `INSERT … SELECT` stores in
  the same session; INSERT itself is held to fixed instants in three zones.
  `a_value_past_the_range_answers_as_insert_does_on_every_door`: a `DATE`, a `TIMESTAMP_NTZ`
  and a `TIMESTAMP` past 2262 through the same doors, ANSI on (`[CAST_OVERFLOW]` naming
  `"TIMESTAMPTZ_NS"`) and off (NULL in a nullable column, the non-nullable refusal in a
  required one). On main both tests fail, the second by a panic in Arrow's cast.
  `a_dictionary_encoded_wall_stores_inserts_instant_on_the_overwrite_doors` (R-008 fold 1,
  2026-10-10): the same four walls Dictionary-encoded in a temp view go through `OVERWRITE`,
  `BY NAME`, `OVERWRITE … BY NAME` and dynamic partition `OVERWRITE` in America/New_York into
  a partitioned table; each must store what `INSERT … SELECT` of the same walls plain stores,
  and INSERT itself is held to the fixed New York instants (INSERT of the encoded source
  refuses, as the kernel refuses an encoded argument). Kills the mutant that stops seeing
  through `Dictionary` for the zoned target at the store.
- [ice_tsns_type_planner_1_update_forms.rs](timestamps/ice_tsns_type_planner_1_update_forms.rs) —
  **ICE-TSNS-TYPE-PLANNER-1, ruling 91 (2026-10-15):** in an America/New_York session, a
  `timestamp_ns` and a `timestamptz_ns` source into a `TIMESTAMP` column, copy-on-write and
  merge-on-read: `UPDATE … SET v = c`, the same with `WHERE id >= 0`, and `SET v = CAST(c
  AS TIMESTAMP) WHERE id >= 0` store one value (a pre-1970 value with digits below the
  microsecond among them). Red with the identity UPDATE seam reverted alone.
- `timestamp_ns_wall_doors.rs`, `an_out_of_range_literal_reports_inserts_overflow_on_unfiltered_update` — **ICE-TSNS-UPDATE-RANGE-CLASS-1 (2026-10-26, U-4, R-012):** the same 16 cells as the facade pin, one unfiltered `UPDATE` per literal on COW and MOR tables in UTC, New York and Kolkata, each equal to INSERT's error text.
- [timestamp_ns_wall_doors.rs](timestamps/timestamp_ns_wall_doors.rs) — **ICE-TSNS-MERGE-WALL-1
  (2026-10-09):** the readiness review's first probe test, ported unchanged in substance. In
  an America/New_York session `INSERT … VALUES` and `MERGE … INSERT *` of one `TIMESTAMP`
  literal into a `timestamp_ns` column must store one value. Red on main `40fc916f`
  (INSERT `1767323045123456000`, MERGE `1767341045123456000`).
  **The Rust-door matrix (same unit):** six `timestamptz_ns` instants with non-zero digits
  below the microsecond (before the epoch, on each side of New York's gap, the two instants
  of one overlap wall) go through eight doors — `INSERT … SELECT`, `INSERT OVERWRITE`,
  `REPLACE WHERE`, MERGE insert, MERGE `INSERT *`, MERGE update, `UPDATE` with and without a
  `WHERE` — in UTC, America/New_York and Asia/Kolkata.
  `every_door_stores_a_nanosecond_instant_as_its_session_wall` asserts the Arrow type and the
  int64 walls of a `timestamp_ns` target;
  `every_door_keeps_a_nanosecond_instant_in_a_zoned_column` is the `timestamptz_ns` control.
  The expected walls are the facade matrix's `zoneinfo` values. Mutants M1, M2 and M3 of
  the ledger each red the wall test at the door they break.
  **Fold 1 (2026-10-09), pins from the verify.**
  `a_nested_microsecond_ntz_field_keeps_the_split_main_has` holds the control: field
  assignment stores the session wall, the other four doors the UTC wall (parity row
  ICE-TSNS-SQL-1-R-011, OPEN).
  `an_overflowing_literal_stores_null_without_ansi_as_insert_does` is the 42 cells' shape:
  four far literals and each zone's edge instant through `UPDATE … WHERE` (both row-level
  modes) and `MERGE … INSERT VALUES`.
  `an_overflowing_wall_source_answers_as_insert_select_on_the_overwrite_doors` puts a
  `TIMESTAMP_NTZ` and a `DATE` past each end of the range through `INSERT OVERWRITE` and
  `INSERT … BY NAME`, ANSI on and off. `untouched_rows_carry_their_nanosecond_ticks` is the
  carry pin the facade module gave up: DELETE, sibling UPDATE and MERGE and the three
  maintenance rewrites, both row-level modes, `timestamp_ns` and `timestamptz_ns`.
  The two nested store pins of fold 1 left with the split; the nested pins are the next row.
  **ICE-NTZ-NESTED-REFUSE-1 (2026-10-20):** the control above is rewritten into
  `a_nested_microsecond_ntz_field_refuses_an_instant_outside_utc`: in New York and Kolkata the
  six doors refuse the instant with R-011's text and the three seeded rows keep a NULL leaf; in
  UTC they store `1767323045123456`, the wall main stored.
- [timestamp_ns_nested_shapes.rs](timestamps/timestamp_ns_nested_shapes.rs) —
  **ICE-TSNS-MERGE-WALL-1, the split (2026-10-09):** a nested `timestamp_ns` leaf is refused.
  `every_door_refuses_a_nested_nanosecond_leaf_and_writes_nothing` puts nine shapes (struct,
  struct in struct, array of struct, array, struct of array, map value, map key, map of
  struct, a struct with one field renamed) through seventeen doors in two zones: `INSERT`
  with `VALUES`, `SELECT`, a column list, `BY NAME` (named and star), `OVERWRITE` (both),
  `REPLACE WHERE`, the four MERGE arms, `UPDATE` with and without a `WHERE`, and the three
  routes the last verify leaked through that SQL can spell (an array element, a temporary
  view, a subquery). Each must take the named refusal with the target's leaf path, and per
  shape no file may appear under the warehouse and no snapshot be added.
  `a_field_assignment_into_the_leaf_is_refused_too` covers `SET st.v = …` through UPDATE and
  MERGE. `the_refusal_names_the_table_the_column_and_the_leaf` holds the whole text, on the
  door that used to name the source expression.
  `a_statement_that_does_not_supply_the_column_runs_and_carries_its_rows` seeds a table by
  CTAS (not gated) in both row-level modes and runs twelve statements that omit the column or
  give it a bare `NULL` (INSERT forms, sibling UPDATE and MERGE, DELETE), two maintenance
  calls and a time-travel read: all run and the seeded leaf reads back every nanosecond.
  `a_nested_zoned_or_microsecond_leaf_is_not_guarded` is the control.
  `an_update_with_no_where_refuses_a_value_narrowed_from_nanoseconds` is the top-level pin of
  `refuse_narrowed_update`: four spellings (the narrowing in the THEN branch, in the ELSE
  branch, in `if` and in an array element) from a `timestamp_ns` and a `timestamptz_ns`
  source are refused and store nothing; a plain column, a typed NULL, a zoned source, a
  literal, a microsecond literal beside an untyped NULL and a narrowing that sits only in a
  `CASE` condition store; `CAST(c AS TIMESTAMP)` and `date_trunc` with a `WHERE` still store.
  **ICE-NTZ-NESTED-REFUSE-1 (2026-10-20):** the control's nested `TIMESTAMP_NTZ` row stored the
  UTC wall of a New York instant; it now asserts R-011's refusal (not R-015's text), dated in
  the test's doc comment.
  **ZONE-SEAM-1 fix round 3 (2026-10-23, owner ruling on verifier round 2 S1-3):**
  `a_partitioned_insert_refuses_a_nested_nanosecond_leaf_even_for_a_bare_null`: a
  format-version 3 table with `st STRUCT<v: timestamp_ns, n: INT>` partitioned by `k`, the
  partition column last, first and in the middle; a static and a dynamic `INSERT OVERWRITE` and
  `INSERT INTO`; a bare `NULL` and a value; UTC and New York: R-015's refusal and no new file in
  all 48 cells. Red on fix round 2's head (`b74f17e0`): the 24 bare-`NULL` cells stored.
  **NS-TRUTHUP-1 (2026-10-26):** the `insert values` and `insert overwrite values` doors of
  `every_door_refuses_a_nested_nanosecond_leaf_and_writes_nothing` pin the refusal of
  `CAST('…' AS timestamp_ns)` literals inside `array(…)`, `named_struct(…)` and `map(…)` with the
  named refusal and no file written. The `TIMESTAMP`-literal refusals of registry row R-018 part 1
  are recorded in the evidence file (cells `r018.*`), not pinned here.
- [ntz_nested_refuse.rs](timestamps/ntz_nested_refuse.rs) — **ICE-NTZ-NESTED-REFUSE-1 (U-8, 2026-10-20),
  parity row R-011:** outside UTC a nested microsecond `TIMESTAMP_NTZ` leaf refuses an instant.
  `every_door_refuses_an_instant_outside_utc_and_writes_nothing`: five shapes (struct, struct in
  struct, array, array of struct, map value) through eighteen doors (`INSERT` with `VALUES`,
  `SELECT`, a column list, `BY NAME` named and star, `OVERWRITE` both, `REPLACE WHERE`, the
  MERGE insert arms built in the source and in the clause, `INSERT *`, MERGE update and
  `UPDATE SET *`, `UPDATE` with and without `WHERE`, a temporary view, a subquery, a scalar
  subquery in `VALUES`) in New York and Kolkata: the text with the leaf path, no file, no
  snapshot. `a_field_assignment_of_an_instant_refuses_too`: five field doors that stored the
  session wall on main. `the_refusal_names_the_table_the_column_and_the_leaf`: the whole text
  and no deleting word in it. `a_wall_or_the_hints_cast_stores_outside_utc_and_the_plain_update_refuses_the_cast`:
  sixteen doors store a wall and the hint's `CAST` stores the session wall, except the plain
  `UPDATE` above the leaf, which refuses the cast; the field assignment of the cast stores the
  session wall. `a_statement_that_does_not_supply_the_column_runs_and_carries_its_rows`: ten
  statements and two maintenance calls keep the stored wall.
  `a_zoned_leaf_and_a_top_level_ntz_column_are_not_guarded`: the controls, and R-015's text
  first on a struct holding both leaves.
  `the_type_read_follows_a_cte_skips_a_zoned_sibling_and_fails_closed`: a wall through
  `WITH … INSERT` passes the gate (main answers "not implemented"), an instant through it
  refuses, an instant into a zoned sibling field
  stores, and an unplannable value refuses. **Mutants (§7 of the ledger):** M1 the zone
  condition always on, M2 a failed plan read as naive, M3 the plain `UPDATE` sub-expression
  rule removed, M4 the struct arm of `holds_zoned_timestamp` removed, M5 the field-path pruning
  removed, M6 `PREPARE` decided by the zone, M7 the every-column fallback removed (M2b: a
  failed INSERT plan read as naive); each reds a named pin.
  (`the_type_read_follows_a_cte_skips_a_zoned_sibling_and_fails_closed` holds C-001 and C-004;
  `a_frame_through_a_repartition_or_an_unmodelled_node_refuses` holds C-034, described with
  `ntz_nested_refuse_casts.rs` below.)
- `ntz_into_ltz_nested.rs` — **WRITE-SPINE-1 step 2 (2026-10-25):** pin 6, `a_nested_zone_pair_in_an_assignment_names_the_seam`, named by the order (WS2-23).
- [map_timestamp_key_zone_seam.rs](timestamps/map_timestamp_key_zone_seam.rs) — **NESTED-LITERAL-SEAM-1 (2026-10-27, fix rounds 1 and 2):** the MAP timestamp key through the Spark door, in New York and Kolkata, with Spark's values. `map_date_keys_store_the_session_midnight_through_insert_by_name` stores a date literal and a date column as a `MAP<TIMESTAMP, …>` key on an `INSERT … BY NAME` (door D3); `map_date_keys_store_the_session_midnight_through_update_and_merge` stores a date literal key on an `UPDATE` (door D10) and a date literal and a date column key on a `MERGE … UPDATE SET` (door D8); `map_key_casts_on_the_read_path_answer_spark_values` answers the four read-path `CAST` shapes of a map with a date, wall or instant key, which main answered on the UTC reading. Product-seam pairs: `crates/repark-functions/src/tests/zone_seam_pairs.rs`.
- [ntz_into_ltz_nested.rs](timestamps/ntz_into_ltz_nested.rs) — **ZONE-SEAM-1 step 3c (2026-10-22, ruling
  ZS-9):** a nested `TIMESTAMP_NTZ` value (a container cast of an instant, a `TIMESTAMP_NTZ`
  literal) into a `STRUCT<v: TIMESTAMP, n: INT>` column refuses outside UTC, with the whole text
  and no value written, on the store doors (`INSERT … BY NAME`, `INSERT OVERWRITE` from a query and
  from `VALUES`, MERGE `INSERT`, MERGE `UPDATE SET t.st =`, MERGE `UPDATE SET *`, plain `UPDATE`);
  stores the wall read in UTC on the same doors in a UTC session; and stores the wall read in New
  York on the doors that convert in the plan (positional `INSERT … SELECT` and `VALUES`, a MERGE
  assignment to the leaf, `BY NAME` of a leaf cast to `TIMESTAMP`).
  *Fix round 1 (2026-10-22, verifier S1-1):*
  `a_partitioned_overwrite_refuses_a_nested_wall_outside_utc_and_writes_no_file` holds six
  spellings of `INSERT OVERWRITE … PARTITION` on a table partitioned by `k` (a `SELECT` of a
  literal, a `SELECT` of a column of `ice.ns.src`, `VALUES`, a column list, the `TABLE` keyword, a
  dynamic `PARTITION (k)`), each with an instant struct cast to `TIMESTAMP_NTZ` and with a
  `TIMESTAMP_NTZ` value, in New York, Sydney and Kathmandu: the whole refusal text, the data file
  count unchanged from the seed's, no value stored. Red on `58321e94` (all 36 cells stored);
  `a_partitioned_overwrite_in_utc_stores_the_utc_read` is the UTC control on the same twelve
  writes.
  *Fix round 1 (2026-10-22, verifier S1-2):* `an_update_of_an_inner_struct_with_a_wall_refuses_outside_utc`
  (`UPDATE … SET st.i = named_struct('v', TIMESTAMP_NTZ …)` on `STRUCT<i: STRUCT<v: TIMESTAMP>>`
  refuses naming `st`.`i`.`v`, the seed kept; reds when `type_at` answers the column type for any
  path) and `a_plain_update_of_a_struct_with_a_cast_wall_text_stores_spark_instant` (the plain
  `UPDATE` exemption: `CAST('<wall>' AS TIMESTAMP_NTZ)` in the struct stores Spark's New York
  instant; reds when the exemption is removed).
  *Fix round 2 (2026-10-23, verifier round 2 S1-1):*
  `a_partition_column_before_the_struct_still_refuses_outside_utc_and_writes_no_file` puts the
  partition column FIRST (`(k, id, st)`) and in the MIDDLE (`(id, k, st)`) of the schema, for a
  static `PARTITION (k = 0)` and a dynamic `PARTITION (k)` `INSERT OVERWRITE`, each with an
  instant struct cast to `TIMESTAMP_NTZ` and with a `TIMESTAMP_NTZ` value, in New York and
  Sydney: the whole refusal text, the data file count unchanged from the seed's, no value stored
  (16 cells); `a_partition_column_before_the_struct_stores_the_utc_read_in_utc` is the UTC control
  on the same eight writes. The earlier partitioned pins keep the column last, where the struct
  column has one index with or without the partition skip. Red on the verifier's mutants Y2 (the
  router hands the gate an empty clause) and Y3 (a dynamic name skipped as static).
  *Fix round 3 (2026-10-23, item A):*
  `a_plain_update_with_an_unshifted_wall_beside_the_shifted_cast_refuses_outside_utc`: three
  values (an extract of a container cast beside the cast leaf; an extract leaf with the cast only
  inside an `INT` field's `CASE`; a `TIMESTAMP_NTZ` literal beside the cast leaf) through the
  plain `UPDATE` and the MERGE twin (the control), in New York and Sydney: the whole refusal, the
  data file count unchanged, no value stored. Red on `b74f17e0`: the six plain-`UPDATE` cells
  stored. `a_plain_update_with_two_walls_in_utc_stores_the_utc_read` is the UTC control;
  `a_plain_update_whose_only_wall_is_the_shifted_cast_stores_spark_instant` holds the exemption
  (the text cast stores the New York and Sydney read, the instant cast stores the instant).
  *Fold 4 (2026-10-23, verifier round 3 S1-2):*
  `a_plain_update_whose_only_naive_leaf_is_a_try_cast_stores_spark_instant` holds the `TRY_CAST`
  half of the exemption in New York: wall text stores the New York read, bad text stores `NULL`,
  an instant stores the instant, and the two-leaf `(CAST(instant), TRY_CAST(wall))` stores both;
  mutant Z6 (only the `CAST` name exempts) reds it.
  **GATE-RETIRE-1 (2026-10-25, GR-9):** the expected hint of `the_refusal_names_the_table_the_column_and_the_leaf`
  says a whole-struct cast is refused unless its fields line up with the target's (ledger C-002). The round-1
  pin `a_whole_container_cast_of_an_instant_stores_the_session_wall_and_the_hint_no_longer_names_it` is renamed
  `a_whole_struct_cast_whose_fields_line_up_stores_the_session_wall_and_the_hint_says_so`: a same-position
  whole-struct `CAST` INSERT of an instant in New York stores 1767305045123456, Spark's value for census cell
  `ctas.append.struct_ntz.inst.new_york`, in one snapshot, and its refusal half asserts the clause. The four
  new pins hold the arm's refusals (ledger C-005): `an_arity_mismatch_whole_struct_cast_is_refused_outside_utc_and_writes_nothing`
  and `a_cross_position_try_cast_of_a_whole_struct_is_refused_outside_utc_and_writes_nothing` (helper
  `refused_and_unwritten`: CANNOT_SAFELY_CAST with the hint, no snapshot), and
  `an_update_assigning_a_cross_position_whole_struct_cast_is_refused_outside_utc` and
  `a_merge_updating_a_cross_position_whole_struct_cast_is_refused_outside_utc` (helper `refused_and_seed_only`:
  the same refusal, and the table keeps its seed snapshot only).
  **Coverage attestation (2026-10-25, ledger C-004):** the GATE-RETIRE-1 attestation is filed from the Muse MAX round-2 verdict on `5b46c6b0` (PASS); its refusal pins are the four new pins above.
- [ntz_nested_refuse_casts.rs](timestamps/ntz_nested_refuse_casts.rs) — **ICE-NTZ-NESTED-REFUSE-1, fix
  round 1 (2026-10-20, after the verifier's FAIL on PR #1124):**
  `a_container_cast_of_an_instant_refuses_on_every_door_outside_utc`: a `CAST` or `TRY_CAST`
  of a whole struct or array holding an instant, through fourteen doors (`INSERT … SELECT`,
  `VALUES`, `TRY_CAST`, a cast of a zoned struct column, MERGE insert values, MERGE update set
  and `UPDATE SET *`, the plain `UPDATE`, a static `PARTITION`, a branch, a temporary view, a
  catalog view, `REPLACE WHERE` from a frame view, an array) in New York and Kolkata: the
  refusal, no file, no snapshot. `a_container_cast_of_an_instant_stores_the_wall_in_a_utc_session`:
  the same doors store the UTC wall in UTC. `the_leaf_cast_and_a_container_cast_of_a_wall_still_store_outside_utc`:
  the hint's leaf cast (struct, array, `transform`, MERGE) stores the session wall, a container
  cast of a wall or a string stores the wall.
  `a_prepared_write_with_a_parameter_that_supplies_the_column_refuses_in_every_zone`: six
  parameterised `PREPARE` forms refuse in UTC and New York; a `PREPARE` that does not supply
  the column, and two with no parameter, prepare and execute.
  `the_plain_update_refuses_a_timestamp_ntz_cast_in_a_whole_struct_outside_utc`: a string,
  `TRY_CAST`, a cast of a wall literal and an array refuse there; a literal, `to_timestamp_ntz`,
  the field assignment and MERGE store the wall; UTC stores the wall, a date cast midnight.
  `the_type_read_never_runs_the_source`: a counting function is called as often in New York as
  in UTC across an `INSERT`, an `UPDATE` and a `MERGE`; refused, it is never called, and no
  snapshot, file or view is left. A map value built by `map(<column>)` is not pinned: DataFusion's
  `map()` constructor over a column value panics (`list array`) on main as well, for any value
  type and in a plain `SELECT`, before any store (MAP-COLUMN-PANIC-1; corrected in fix round 2,
  round 1 blamed the container cast). The round's door matrix and named-shape probe
  (`task/wo/ice-ntz-nested-refuse-1/evidence/`) and its seven hand mutants (ledger §10: each
  one-line revert of a round-1 rule reds one of these pins) back the same rules.
  **Fix round 2 (2026-10-20, after the verifier's round-1 FAIL):**
  `the_plain_update_stores_a_wall_beside_a_zoned_sub_expression`: on the plain `UPDATE` of a
  whole struct, `to_timestamp_ntz(<instant>)` (also over `coalesce` of a zoned column) stores
  the session wall, and a wall beside a zoned column that feeds only an `INT` field or a
  condition stores the wall, in New York and Kolkata, as Spark and main do; round 1 refused all
  four (verifier S1-2). `the_cast_walk_reads_only_what_reaches_the_column`: a container cast
  of an instant in an `EXISTS` of a `WHERE`, in a `WHERE` and in a sibling `ARRAY<STRING>`
  column no longer refuses and the wall stores; through a derived table, a `UNION ALL` branch,
  a join side, `first_value … OVER`, a `GROUP BY`, a temporary view and a MERGE source it still
  refuses and adds no snapshot (verifier S1-3). With the walk disabled, each of the seven
  stores. `a_subquery_in_the_columns_expression_is_read_whole`: a scalar subquery returning a
  container cast of an instant (directly, through a derived table, as a MERGE update value)
  refuses, and so does an `IN` or `EXISTS` subquery holding one inside the column's own
  expression (read whole, fail closed); a scalar subquery of a wall or of the leaf cast stores
  (verifier S1-4: removing the subquery read stores the UTC wall).
  `a_view_the_write_reads_is_inlined_before_the_walk`: a catalog view and a frame view leave no
  scan whose source carries a logical plan, and a SQL temporary view leaves a
  `ReplanningTempView` scan; the premise on which round 1's frame-view branch was removed as
  dead (verifier S3-2).
  **Fix round 3 (2026-10-21, after the verifier's round-2 FAIL, ledger C-033):**
  `the_cast_walk_reads_only_what_reaches_the_column` adds `LATERAL (SELECT a.c AS s)` over a
  derived table that holds a container cast of an instant, on `INSERT` and as a MERGE source:
  each refuses and adds no snapshot (round 2 stored the UTC wall; the verifier's mutant L16, a
  `Subquery` node that stops the walk, stores it again). A lateral that returns only the wall
  sibling of that cast stores the wall, so the walk follows the one outer reference the column
  uses, not the whole left side.
  The same pin now holds every lineage arm that opens a hole when it stops (ledger C-034,
  verifier round-2 S1-3): `SELECT DISTINCT`, a `LIMIT` inside a derived table, a derived table
  read beside a window, `VALUES` whose second row holds the cast, a top-level `ORDER BY`, and a
  lateral whose outer relation shares its alias with an outer relation that holds a wall, and a
  lateral nested in a lateral's body under the same alias (the reference resolves in the
  nearest scope, and past it in the scopes outside it). `a_frame_through_a_repartition_or_an_unmodelled_node_refuses`
  (`ntz_nested_refuse.rs`) writes from a frame view through `repartition` and one through
  `distinct_on` (read whole); each refuses and adds no snapshot. Each pin fails under its
  one-line mutant (L5, L7, L8, L9, L13, L14, L18, R5, R6).
  The over-refusal classes the round lists with their counts (ledger C-035) are held by pins
  already here: the `PREPARE` pins and, in `tests/unit/`, `only_a_utc_zone_lets_an_instant_through`.
  `a_view_the_write_reads_is_inlined_before_the_walk` plans through `ReparkSession::sql`, which
  reaches `router::execute_calibrated`, the function the type read's `planned()` calls, on the
  same text (ledger C-040, verifier round-2 S3-3). The verifier rounds' outcomes are C-036 to
  C-039.
  **Owner ruling 1 (2026-10-21, ledger C-041):** `a_subquery_in_the_columns_expression_is_read_whole`
  is renamed `a_scalar_subquery_is_read_by_its_output_and_a_boolean_subquery_is_skipped`. A
  scalar subquery that returns a container cast of an instant (directly, through a derived
  table, as a MERGE update value, over a temporary view, nested, or as an outer column followed
  back out) still refuses and adds no snapshot; a scalar subquery whose cast feeds only its own
  `WHERE`, or a column it does not return, a correlated one whose outer reference feeds only its
  `WHERE`, and an `EXISTS` in the value store the wall in New York and Kolkata. Each storing
  cell refuses on the round-2 walk.
  **Owner ruling 3 (2026-10-21, ledger C-042):** `only_a_utc_zone_lets_an_instant_through`
  (`tests/unit/`) now stores in `Etc/UTC`, `Etc/GMT`, `Etc/Universal`, `Etc/Zulu`, `Zulu` and
  `GMT0` beside the spellings it held, and refuses in `Africa/Abidjan`, `Atlantic/Reykjavik`,
  `Europe/London` and the non-zero zones.
  After the rulings (ledger C-043): `a_frame_through_a_repartition_or_an_unmodelled_node_refuses`
  adds a `DISTINCT ON` frame over a SQL temporary view, read whole into the view (mutant M8a),
  and `router::nested_ns::tests::only_a_pure_utc_alias_counts_as_utc` writes its alias list out
  rather than reading the set it tests (mutant Z3).
  The `PREPARE` pins above also hold fix round 2's corrected statement: a UTC session refuses
  a `PREPARE` of an instant or of a parameter that supplies the column, and nothing else; the
  correct cells that costs are counted in the ledger (verifier S2-3, S2-4).
  The map residue named above is C-026. Not pinned, stated as a residue (CONTAINER-CAST-ZONE-1,
  C-027): a container cast or `from_json(to_json(…))` whose zoned leaf passes through `STRING`,
  `DATE` or `BIGINT`, and the six table-creating writers, store the UTC wall outside UTC on main
  as on this build. The plain `UPDATE` pins above hold C-028's corrected statement.
  The whole-text pin in `ntz_nested_refuse.rs` holds fix round 2's hint, which names
  `col.cast("timestamp_ntz")` for a DataFrame (C-029).
  The round's door matrix and named-shape probe (C-030), its 35 hand mutants, each killed by
  one of these pins or the router's unit test (C-031), and its gates (C-032) back the same
  rules.
  **Fix round 4 (2026-10-21, after the verifier's round-3 FAIL, ledger C-045, C-046):**
  `a_scalar_subquery_returning_the_container_cast_under_an_unnest_refuses` (`ntz_nested_refuse.rs`)
  plans a frame whose projection holds a scalar subquery that returns the container cast of an
  instant, unnests an array column above it (`DataFrame::unnest_columns`, the node a DataFrame
  `explode` builds, read whole), registers the frame as a temporary view and runs
  `INSERT INTO … SELECT … FROM <view>`: it refuses in New York and Kolkata with the hint and adds
  no snapshot. The control, the same frame whose subquery returns the wall, stores the UTC wall.
  The pin fails under mutant M10 (`plan_has` reads a whole-read node with `apply` in place of
  `apply_with_subqueries`), which survived the 144 earlier pins and stored the UTC wall in New
  York on a DataFrame `explode` written through `writeTo(…).append()`, `withColumn` and
  `append`, `write.insertInto` and an `INSERT … SELECT` from a temporary view; the kill is
  recorded in `task/wo/ice-ntz-nested-refuse-1/evidence/m10-kill-round-4.txt`. The earlier
  equivalence claim for M10 (C-043) is superseded by C-046.
  **Comment strip (fix round 4, ledger C-047):** the `///` lines the unit added to
  `ntz_nested_refuse.rs` (37), `ntz_nested_refuse_casts.rs` (63), `timestamp_ns_nested_shapes.rs`
  (5) and `timestamp_ns_wall_doors.rs` (7) are removed; the rows above hold every test's reason
  and its `pins:` citation. `timestamp_ns_wall_doors.rs`'s main-pin rewrite of 2026-10-20 (the
  six doors now refuse an instant outside UTC with one text and write nothing; UTC stores the
  walls it stored before) and `timestamp_ns_nested_shapes.rs`'s re-pin of the same day (the
  nested `TIMESTAMP_NTZ` row takes R-011's refusal, not the gate's text) are described in the
  paragraphs headed ICE-NTZ-NESTED-REFUSE-1 (2026-10-20) in their rows.
  **ZONE-SEAM-1 (2026-10-22, ruling ZS-4):** the seam rewrites a container cast of an instant
  before the router's gate reads the plan, so R-011's cast arm (`casts_a_zoned_value_to_naive`)
  no longer matches it and the write stores Spark's session wall. Five pins that held the
  refusal now hold the stored value outside UTC, per statement: in `ntz_nested_refuse_casts.rs`,
  `a_container_cast_of_an_instant_stores_the_session_wall_on_every_door_outside_utc` (the 14
  doors of `CONTAINER_CASTS`, a fresh catalog each), `the_cast_walk_reads_only_what_reaches_the_column`
  (each `ON_LINEAGE` statement into its own table: the session wall, beside `w`'s UTC wall for the
  `UNION ALL` and the `VALUES` rows) and
  `a_scalar_subquery_is_read_by_its_output_and_a_boolean_subquery_is_skipped` (each
  `IN_A_SUBQUERY` statement into its own table); in `ntz_nested_refuse.rs`,
  `a_frame_through_a_repartition_or_an_unmodelled_node_stores_the_session_wall` and
  `a_scalar_subquery_returning_the_container_cast_under_an_unnest_stores_the_session_wall`. Two
  statements (`(SELECT q.s)` over a derived table, and a `LATERAL` inside a `LATERAL`) fail on
  the head with the engine's own error; the pin holds that the same statement with the wall
  `named_struct('v', w, 'n', 1)` in place of the cast fails with the same text, so the failure is
  not the seam's. The plain `UPDATE` refusal (`shifts_in_an_update`) and every other refusal in
  both files are unchanged.
  **Count (fix round 4, ledger C-048):** `docs/spark-sql-iceberg-parity.md` R-011 counts ruling 2's
  over-refused correct cells as 16 in 8 shapes: the verifier's scalar-subquery shape, `INSERT INTO
  ice.ns.t SELECT id, (SELECT named_struct('v', w, 'n', size(CAST(array(x) AS
  ARRAY<TIMESTAMP_NTZ>))) FROM ice.ns.src LIMIT 1), 0 FROM ice.ns.src`, joins the sibling-field
  class (2 cells, New York and Kolkata; Spark and main store the wall, the build refuses). The
  count covers the shapes measured and the class is open-ended.
  **Gates (fix round 4, ledger C-049):** on the merged head the 3168-cell door matrix and the
  84-cell named-shape probe answer cell for cell as the committed head files (360 and 48 moved
  against main, every one to the refusal), and the unit's live module passes 67 of 67.
  **Owner ruling (2026-10-21, ledger C-050):** the New York nested-NTZ `INSERT` cell, which reads
  1.04–1.09x of main across four measurements (the type read's planning, about 3 ms per
  statement), is accepted as cost until GATE-RETIRE-1; the 1.05x gate does not move.
  **Cost ruling restated (2026-10-21, ledger C-051):** the ruled cell is an `INSERT` of a
  `named_struct` holding a `TIMESTAMP_NTZ` value in a non-UTC session zone (New York measured).
  It reads 1.00–1.15x of main across six measurements (builder 1.082 and 1.038, verifier 1.090
  and 1.050, fix round 4 1.147 and 1.004; main's 10-run rounds spread 24–33 ms, so the cell is
  bimodal), at or over the 1.05x gate on four of them; R-011 and the v1.5.6 notes draft state
  all six.
  **ICE-TSNS-TYPE-PLANNER-1 re-pin (R-017, ruling 100, 2026-10-15):** R-017's pin moves with
  R-017's fix: `an_update_with_no_where_stores_a_value_beside_a_null_as_its_source_stores`
  (was `an_update_with_no_where_refuses_a_value_narrowed_from_nanoseconds`) asserts that
  `UPDATE … SET v = CASE WHEN id > 0 THEN c ELSE NULL END` and its three sibling spellings
  (`NULL_SIBLING_UPDATES`) store what `SET v = c` stores, nine digits, for a `timestamp_ns`
  and a `timestamptz_ns` source. Oracle: Spark 4.1.2's microsecond twin of the four statements
  (Iceberg 1.11.0, New York, 2026-10-15) stores `c` unchanged; a NULL takes its sibling's
  type.
  **EXPLAIN-DML-WRITE-1 (2026-10-21, ruling 141):** the three prepared `INSERT` controls of
  `a_prepared_write_with_a_parameter_that_supplies_the_column_refuses_in_every_zone` now take the
  ruled `PREPARE` text (never the NTZ hint), their `EXECUTE`s fail and nothing is stored.

## I want to...

| ...do this | go to |
|---|---|
| See the door-installed session end-to-end pin | [session_extension.rs](semantics/session_extension.rs) |
| See test ownership notes | [map.md](map.md) |
| Read the extension under test | [../src/extension.rs](../src/extension.rs) |
| See the TA SQL route pinned bit-exact | [ta_window.rs](semantics/ta_window.rs) |
| See the session-timezone class pinned at the Spark door + DataFrame API | [session_timezone.rs](timestamps/session_timezone.rs) |
| See the same class at the ANSI door | [../../repark-sql/tests/session_timezone_ansi_door.rs](../../repark-sql/tests/cross_door/session_timezone_ansi_door.rs) |
| See the same class at the facade | [../../../python/repark/tests/timestamps/test_session_timezone_parity.py](../../../python/repark/tests/timestamps/test_session_timezone_parity.py) |
| See the timestamp-cast epoch-seconds class at the Spark door + DataFrame API | [timestamp_cast_seconds.rs](timestamps/timestamp_cast_seconds.rs) |
| See that class at the ANSI door | [../../repark-sql/tests/timestamp_cast_ansi_door.rs](../../repark-sql/tests/cross_door/timestamp_cast_ansi_door.rs) |
| See that class at the facade | [../../../python/repark/tests/timestamps/test_timestamp_cast_parity.py](../../../python/repark/tests/timestamps/test_timestamp_cast_parity.py) |

## Pointers

- Up: [../map.md](../map.md)
- Unit-level batteries live beside their modules under [../src/](../src/map.md); this
  directory is only for whole-session assemblies.
- `session_extension.rs` covers the session extension seam.

## Debug

- `cargo test -p repark-spark --test semantics session_extension` (or `--test writes ddl_sessions`) runs one
  file. Never `--all-features` (DEVELOPMENT.md PyO3 note).
- `ddl_sessions.rs` failures usually mean a DDL handler regressed (ctas / namespace_ddl /
  catalog_ops), not the session seams — reproduce via the equivalent `session.sql` statement.
- `ta_window.rs` "missing fixture …" means the goldens moved: the path is
  `$CARGO_MANIFEST_DIR/../repark-ta/tests/goldens`, i.e. repark-ta's sibling position in the
  workspace. A *bit* mismatch is an engine/UDF regression, never a goldens edit — see
  [../../repark-ta/map.md#debug](../../repark-ta/map.md).
- `sql_*_window_agg_exec` RED: DataFusion's same-OVER fusion / intervening-filter stacking
  moved. The pin records measured truth (`task/ta1-sql-fusion-ledger.md`); do not "fix"
  the engine in this lane, and do not drop `ema5` from the stacked SELECT (DCE then
  collapses the count to 1).
- Week-53 assertion is ISO-week semantics (2021-01-01 → ISO week 53 of 2020) — a failure there
  is the date shim regressing, not the fixture.
