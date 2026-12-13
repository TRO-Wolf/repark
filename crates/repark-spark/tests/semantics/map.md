# map — repark-spark/tests/semantics

## Purpose

The Spark-door integration binary for resolution and value semantics: struct comparison and
pairing, decimal and float coercion, temp-view name case and folding, the session extension
and the TA window route. One module per former `tests/*.rs` file; a test's name is
`<module>::<name>`. See [../map.md](../map.md).

## Contents

- `main.rs` — one `mod` line per module: `decimal_float_coercion`, `session_extension`, `struct_compare_by_position`, `struct_compare_seat_family`, `struct_pairing_doors`, `ta_window`, `temp_view_name_case`, `temp_view_name_fold`.

- [session_extension.rs](session_extension.rs) — temp view + `session.sql` reaches the Spark date shim (`year`, `weekofyear`) through the installed extension + dialect.

- `struct_compare_by_position.rs`, `struct_compare_seat_family.rs` — STRUCT-COMPARE-BY-POSITION-1 and -SEAT-FAMILY-1: every `sql` cell in its table on the Spark door, by case (#1292: and ANSI flag): Spark's rows, read-back or class (a carded class gap: a refusal); no panic. DML-STRUCT-FIELD-1: 20 map DML cells left the `KNOWN` list. CI speed program packet 4: each table runs in `<old name>_part_K` tests, so nextest spreads it over the cores; part K takes the cells whose index (by-position: in its case and ANSI group) leaves remainder K by the part count. The old name runs no query: it fails when a cell is in no part or in two, or the count moves. Each seat-family part asserts it ran every cell of its part that `runs` counts, so a loop that skips a cell still fails; by-position needs no such assertion, as its loop counts every cell of its groups before any skip.

- [struct_pairing_doors.rs](struct_pairing_doors.rs) —
  **ICE-STRUCT-PAIRING-1 step 1 (2026-10-14), parity row R-016:** the sixteen write doors at
  the Rust door (`ReparkSession::sql`, and `sql_built_with_write_options` with the DataFrame
  writers' SQL, overwrite intent and `source_by_name`) × the shapes `reordered`, `renamed`,
  `extra`, `missing` of a top-level `STRUCT<a: INT, b: INT>`. The expected answer comes from
  Spark's rule in the test (by position on `INSERT`, `VALUES`, `INSERT OVERWRITE`, `REPLACE
  WHERE` and `insertInto`; by name elsewhere), with the refusal's full text and table label.
  `UPDATE` with no `WHERE` keeps main's raw refusal for the reordered shape (parity row
  R-014). Red on main: 34 of 64 cells. **Correction (2026-10-14):** `INSERT … VALUES` with a
  surplus or a missing field keeps main's raw planner refusal (list L1, parity row R-018), as
  the facade fixture holds it; red on main is 32 of 64 cells. Build round 2: the count of
  written rows is `i32::from`, for clippy's `bool_to_int_with_if`; and
  **WRITE-SPINE-1 step 2 fix round 1 (2026-10-25):** the PARTITION carve-out of C-031: `the_partition_overwrite_route_refuses_an_unpaired_struct_with_hint_h1` pins hint H-1 on
  the partition overwrite route: `PARTITION (p = 1)` (S3, `strict_partition_store_cast`)
  refuses with the static-partition hint and `PARTITION (p)` (S2 through
  `write_overwrite_staged_files_from_stream`) with the batch hint, the seeded row kept; the
  same static statement with the struct in the table's field order stores.
  **Build round 3 (2026-10-14, ruling 55(a) F-07):**
  `a_by_name_frame_door_pairs_under_the_session_case_rule` drives the by-name DataFrame door
  (`source_by_name`) with a recased struct under each value of the session's case carrier:
  case-insensitive it stores `{a:1, b:2}`, case-sensitive it refuses with Spark's
  `CANNOT_FIND_DATA` for `` `st`.`a` `` and stores nothing (kills verifier 1's mutant O5, the
  passthrough dropping `caseSensitive`).
  **Exception round (2026-10-15, V2-02):**
  `multi_row_values_refuse_as_spark_when_rows_disagree_on_struct_names` drives a two-row
  `VALUES` through the three column-list spellings (none, `(id, st)`, `(st, id)`) with field
  names that disagree, rows that disagree only in order, and rows that differ only in case
  under each value of the session's case carrier: each disagreement refuses with Spark's
  `INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE` text for `col2` (`col1` for the
  swapped list) and writes neither row; rows that agree, in case-insensitive mode or in an order
  other than the table's, store by position as Spark does.
  **Exception round (2026-10-15, verifier 2's V2-03): the four mutant pins.**
  `a_paired_struct_leaf_spark_refuses_refuses_on_every_insert_spelling` (`INSERT … SELECT`,
  `VALUES`, column-list `VALUES` and `INSERT OVERWRITE` of `named_struct('b', '5', 'a', 1)`
  into `STRUCT<a: BIGINT, b: STRING>` refuse Spark's `CANNOT_SAFELY_CAST` for `` `st`.`a` ``,
  nothing written; kills `V2_L1`, the door-level leaf judge off);
  `a_column_list_values_row_maps_each_value_to_its_listed_column` (`(st, id)` and `(id, st)`
  lists store by position into their listed columns; kills `V2_N3`);
  `the_update_refusal_pairs_under_the_session_case_rule` (case twins under
  `caseSensitive=true`, with and without `WHERE`, refuse `CANNOT_FIND_DATA` for `` `st`.`b` ``;
  kills `V2_N4`); `an_update_from_a_column_subquery_with_a_comparison_stores_spark_value`
  (`WHERE id = 0` from a reordered and an in-order source stores `{a: 1, b: 2}`; kills
  `V2_N5`).
  **ICE-TSNS-FLOOR-DOORS-1 fold 1 (2026-10-14), the door pin the verify asked for.**
  `every_door_stores_a_nanosecond_source_as_insert_does_in_new_york` writes `-1 ns`,
  `-1,001 ns`, an exact microsecond and New York's gap wall (and a NULL row) through the MERGE
  insert arm (column list and `INSERT *`), `INSERT OVERWRITE` and `INSERT … BY NAME`, a
  `timestamp_ns` source into `TIMESTAMP` and a `timestamptz_ns` source into `TIMESTAMP_NTZ`,
  format versions 2 and 3, partitioned by a constant: 64 cells. The expected value is plain
  `INSERT`'s answer in the same America/New_York session, read back in the test, and that
  answer must differ from plain `INSERT` in a UTC session. The verify's mutants M2 (the MERGE
  insert arm reads the wall as UTC) and M10 (the wall is not localised) each red it.

- [decimal_float_coercion.rs](decimal_float_coercion.rs) — WO-2 (xo-muse8 UNIT1
  fix-b): a decimal literal against a DOUBLE/FLOAT column widens the literal to
  DOUBLE (`d = CAST(0.0 AS DOUBLE)`, Spark's analyzed shape), never the column to
  decimal — so NaN rows answer instead of `Overflowing on NaN`. Forty-three
  live-Spark-4.1.2-measured row pins over a NaN/-0.0/null-bearing DOUBLE, FLOAT
  and DECIMAL(6,2) fixture: 26 match Spark (six comparison operators, IN/NOT IN,
  BETWEEN/NOT BETWEEN, negatives, reversed sides, FLOAT with the 0.1f32
  double-widening discriminator, decimal-vs-decimal/decimal-vs-integral
  near-miss controls) and 17 zero-bound `=`/`<>`/`<`/`>=`/IN/BETWEEN cases now answer
  Spark's rows (SIGNED-ZERO-NORMALIZE-1; the message keeps the kernel's totalOrder answer).
  One logical-plan pin: no decimal cast remains, and `d = 0.0` reaches the bound form.

- [ta_window.rs](ta_window.rs) — seven
  `sql_route_*` cases prove the TA window
  UDFs the composed `repark_ta::TaExtension` registers are `f64::to_bits`-identical to the
  `repark_ta` kernels on the crate's own 5000-row OHLC goldens (`../../repark-ta/tests/goldens/*.bin`
  — read, never re-recorded), across single/scalar-param/multi-series/parked-four families,
  `PARTITION BY` scoping, a 12k multi-batch partition, and the non-literal-period refuse.
  Three plan-shape pins cover named `OVER w` and inline same-spec
  `ta_*(…) OVER (PARTITION BY … ORDER BY …)` each plan one `WindowAggExec` (EXPLAIN +
  `create_physical_plan`); an intervening filter between two live windows stacks two
  (`sql_intervening_filter_between_windows_stacks_window_agg_exec`). Ledger:
  [../../../task/ta1-sql-fusion-ledger.md](../../../../task/ledgers/archive/2026-08/2026-08-15-ta1-sql-fusion-ledger.md).

- [temp_view_name_case.rs](temp_view_name_case.rs) — **SPARK-DOOR-TEMP-VIEW-TARGET-1 fix round 1 (2026-10-29):** the temporary-view name fold through a `SparkDialect` `ReparkSession`, 10 tests: an upper-case quoted, an unquoted upper-case and a lower-case view each hold every spelling of its name under the default rule, DELETE, UPDATE, MERGE, INSERT, INSERT OVERWRITE and TRUNCATE refusing, table unchanged; the same on merge-on-read; a view replaced or dropped under another spelling is the same view; a DataFrame view registered under a quoted name holds every spelling; `caseSensitive=true` keeps an upper-case view apart from the lower-case table; `MERGE WITH SCHEMA EVOLUTION` through a view refuses as a merge; a two-part table name writes the table with the view in scope (the control for the Muse S2). Red on the round-0 product code (9 failed, the control passed), green at `3243444a`.

- [temp_view_name_fold.rs](temp_view_name_fold.rs) — **SPARK-DOOR-TEMP-VIEW-TARGET-1 fix round 2 (2026-10-29):** the temporary-view name fold across a switch of `spark.sql.caseSensitive` and for non-ASCII letters, through a real `ReparkSession` with `SparkDialect`; the rule is switched through the session's `SparkCaseSensitiveConfig`, because SQL `SET` of the rule is not a Rust-door path. Five tests: a view created under the default rule keeps its folded name when the rule turns exact, and the reverse; a non-ASCII view name folds with Unicode lower-casing and is exact under the case-sensitive rule; a DataFrame view registered under a non-ASCII name is stored folded. Red at `7e63beb2` (four failed; the non-ASCII exact control passed), green at `50667abb`.

## Pointers

- Up: [../map.md](../map.md)
