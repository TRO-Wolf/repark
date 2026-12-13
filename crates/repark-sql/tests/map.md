# map — repark-sql/tests

WO U5 PR3 (2026-09-25): `cross_door.rs` renames with each door's target spelling (ANSI `ice.sales.orders_v2`, Spark `sales.orders_v2`); the Spark door reads a `RENAME TO` target inside the source catalog (D-RENAME-TABLE).

ICE-MIXED-CASE-1 (2026-09-17): `cross_door.rs` ROW 8 pins the identifier-case split — ANSI refuses, Spark resolves.

## Purpose

Integration tests for the ANSI door: behavior observed from outside the crate. The
end-to-end battery is in `../src/tests.rs`.

## Contents

- [ansi/](ansi/map.md) — the ANSI-door binary (`--test ansi`) and its module rows. `pa_local_fs_policy.rs` stays its own binary: it changes the process's working directory.
- [cross_door/](cross_door/map.md) — the binary for the files that also use `repark_spark` or `repark_ta` (`--test cross_door`), and its module rows.
- `pa_local_fs_policy.rs` — **PA-LOCAL-FS-POLICY-1 (2026-10-15, audit PA-02 to PA-04):** the ANSI door's twin of the Spark pins (`AnsiDialect` on a `ReparkSession` with `SparkExtension`; opt-in sets `repark.sql.allowLocalFilesystemDDL=true` at build): wrapped `COPY`, symlink escapes, `..` and dangling-symlink destinations and byte-5/7/9 locations refuse with the policy error, writing nothing; plain `EXPLAIN` answers; warehouse, in-warehouse-symlink and opt-in controls write. Red on main 5 of 8 (the PA-04 opt-in control: the ANSI door's conf reader never matched the extension's key). **Fix round (2026-10-15, owner ruling 103):** the ANSI twins of the Spark door's `v01_*`, `v02_*`, `v03_*`, leading-space, symlinked-root and metadata-error pins, each outside pin named "writes outside on today's head" asserting no file in the sibling `out/`; the cwd pins run in a child process of the test binary and restore the cwd. **Fix round 2 (2026-10-16, ruling 114 (b)):** the ANSI twins `rv01_ansi_*`, `rv02_ansi_*`, `rv03_ansi_*` and `ansi_the_cells_of_ruling_114_write_where_the_written_path_lands`: the file at its computed path on a write, none under the base on a refusal.

## Pointers

- Up: [../map.md](../map.md). Seam and session-scope rule: `docs/design/session-api.md`.

## Debug

- `ansi_door_string_literals.rs` is byte-frozen (sha256) by
  `python/repark-parity/tests/test_pr_245_revalidation_record.py`; any edit, a comment rewrap
  included, reds that record — revert, never re-hash.
| Symptom | First check |
|---|---|
| `m2_productions_still_need_a_pre_parse_recognizer` RED | The parser now reaches a production expected to require recognition; inspect the matching handler and parser version |
| A stock production stopped parsing | The matching handler may be unreachable; check the DataFusion/sqlparser version bump |
| `session_wiring` RED on the catalog-visible read | The dialect is probably not installed (session default fell back to `DataFusionDialect`, whose CTAS makes a `MemTable`) |
| `ansi_column_def_nanosecond_timestamp_shapes_refuse` RED | The A11 DDL refuse moved or the Iceberg v2 write-path residual came back. Check `create_table::refuse_nanosecond_timestamp_columns` — the needle must name the column, precision 9, and `TIMESTAMP(6)` |
| `ansi_column_def_timestamp_6_create_is_unchanged` RED | A µs-precision CREATE started failing or the Arrow type is no longer `timestamp[us]`. Do not "fix" it by remapping ns → µs (that is the Spark door, not this refuse) |
| `introspection` RED with "not supported unless information_schema is enabled" | The repark-core builder→`SessionConfig` plumbing (`apply_datafusion_config_keys`) regressed; check `cargo test -p repark-core --lib builder_datafusion` first |
| `cross_door` RED on ONE door only | The doors' lowerings drifted — that is the row doing its job (design §6 R3). Compare the two handlers, do not relax the assertion |
| `cross_door_g3e8_refusals_render_identically` RED | The duplicated G3-E8 valve drifted: one door's message text or its target derivation changed without the other's. Fix the copy, never the assertion. |
| `cross_door_identifier_case_folding_*` RED because a quoted wrong-case identifier now RESOLVES | repark has CONVERGED on Apache Spark. Retire `docs/spark-sql-iceberg-parity.md` §3 row ID-1 in the same change (a new dated decision supersedes D3) — never relax the assertion |
| a G11 `cross_door_integer_division_*` / `cross_door_order_by_*` / `cross_door_*_div_by_zero_*` row RED | An intended door split moved. Do not retarget the ANSI half at Spark. |
| `ansi_door_cast_overflow_int_to_tinyint_raises` RED because the CAST wraps or nulls | CAST overflow stopped raising. That is a correctness regression on the ANSI door; do not absorb it into F-Y10-1 (that finding is *arithmetic* wrap, not CAST) |
| `ansi_door_null_keys_never_match_inner_left_semi_anti` RED | 3VL on JOIN keys moved. Do not retarget the ANSI half at Spark. |
| `ansi_door_rows_and_range_frame_values` RED | a ROWS/RANGE frame value moved. Unit-less DATE RANGE `[10,30,60]` is DF-native months; do not "fix" it to Spark's days |
| `ansi_door_sum_f64_bits_at_target_partitions_*` RED | Native-door float-agg bits drifted. Same fixture as G7; do not fudge a bit pattern |
| `extensions_are_session_scoped_not_dialect_scoped` RED | Extension scoping changed. Every `TwoSession` matrix row in BOTH doors needs re-reading before anything else |
| `ansi_door_and_spark_door_agree_under_a_non_utc_session` RED on ONE door | The session timezone stopped being session-scoped (it rides `ConfigOptions`, which every door on the session shares). Check `repark_functions::session_time_zone` and `SparkExtension::configure` before touching the row |
| `a_native_session_without_the_spark_extension_reads_the_stored_zone` RED | A zone-aware extractor leaked into the extension-less profile — check what registers UDFs on a bare session |
| `ta_toll` RED on bit-exactness | Compare against `crates/repark-ta/tests/it/goldens.rs` first — if THAT is green, the divergence is in the window-UDF wrapper or the door, not the kernel |
| `sql_*_window_agg_exec` RED | DataFusion same-OVER fusion / intervening-filter stacking moved. Do not drop `ema5` from the stacked SELECT (DCE fakes a fused count). |

First checks: `cargo test -p repark-sql --test ansi parser_productions`,
`cargo test -p repark-sql --test ansi session_wiring`, `--test ansi introspection`,
`--test cross_door ta_toll`, `--test cross_door cross_door::`, `--test ansi ansi_door_values`,
`--test ansi ansi_door_join_null_keys`, `--test ansi ansi_door_window_frames`,
`--test ansi ansi_door_float_agg`.
Escalate to: [../map.md#debug](../map.md).
- **FNP-4B remediation (2026-09-15):** one added comment line removed from `cross_door.rs`; ceiling ratcheted 1259 → 1258.
- **ICE-TT-RESOLVE-1 round 2 (2026-09-19):** call sites use the 3-arg `EngineContext::new` again; the zone flows only through `new_with_time_zone`.
