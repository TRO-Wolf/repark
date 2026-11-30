# Card GSET-EMPTY-1: a grouping set holding `()` answers one row over an empty input

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29, verbatim: "GSET-EMPTY-1: card it now as S1 and label-blocking. It is its own unit after the date PRs. Its step 0 picks the seat and measures the native door's answer before any design."

**Status:** built 2026-11-30, seat A gated to the Spark door (the owner, 2026-11-30: "build seat A, gated, fence 170. The native door keeps the SQL-standard row."). Filed 2026-11-29, not dispatched until then.

**Unit order:** it runs after the STORE-STRING-ASSIGN-1 and VALUES-POSITION-CAST-1 unit (the owner, 2026-11-29); see the [rulings record](../../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-29.md).

**Severity: S1, label-blocking** (the owner, 2026-11-29).

## The divergence

Over an empty input, `GROUP BY ROLLUP(…)`, `CUBE(…)`, `GROUPING SETS (…, ())` and `GROUPING SETS (())` answer one row on main `862d7155a`, also when the key is a column: `SELECT id, count(*) FROM e GROUP BY ROLLUP(id)` and `… GROUP BY GROUPING SETS ((id), ())` answer `[NULL, 0]`. Spark 4.1.2 answers no row. An `INSERT … SELECT … GROUP BY ROLLUP(id)` from an empty table stores that row; Spark stores none.

## Measured

171 cells in the GROUPBY-CONST-EMPTY-1 step grid (class OTHER, cause GSET-EMPTY), all `SELECT` answers, 99 with ANSI on and 72 with ANSI off, over New York and UTC with built `TIMESTAMP_LTZ` and `TIMESTAMP_NTZ`; inputs an empty Iceberg table, an empty view, `LIMIT 0` and a `WHERE` that keeps no row; key shapes `ROLLUP`, `CUBE` and `GROUPING SETS` with constant and column keys. The grid is held outside the repository (orchestrator scratch), so its raw cells are not committed.

## Not the constant-key seat

The optimised plan keeps its grouping set, so DataFusion's `eliminate_group_by_constant` is not the cause. That cause is GROUPBY-CONST-EMPTY-1, carded in [its card](../groupby-const-empty-1-card-2026-11-29.md) (#1451, merged 2026-11-29). Round 1 of that unit read the row as coming from the physical aggregate's `()` set. Its fix does not close this card: `GROUP BY ROLLUP(id)` over an empty table still answers `[NULL, 0]` on round 1's package.

## The date PRs reach it

On #1449's head, `INSERT … SELECT CAST('2024-06-15 12:34' AS DATE), count(*) FROM <empty> GROUP BY ROLLUP(id)` stores `[2024-06-15, 0]` where main refuses the text. Main stores the same row for `DATE'2024-06-15'`, and Spark stores no row for either. #1448's head does the same through `to_timestamp('2024-06-15 12:34:56.5', 'yyyy-MM-dd HH:mm:ss.SSSSSS')`. Under the owner's twin rule of 2026-11-29 these cells are card lines on the date PRs, carried by this card.

## Step 0 (2026-11-30)

The native door (`repark.sql()`) answers DataFusion's SQL-standard row on 309 of its 786 cells, as main's Spark door
does. The row is DataFusion's by design: its partial aggregate interns the all-NULL `()` group when its partition saw
no row (`init_empty_grouping_sets`, "standard SQL semantics for a grand total group"), and 55.2.0 keeps it. Spark's
`Expand` emits no row for an empty input, so its keyed aggregate has no group. No RePark rule adds the row.

## Built (2026-11-30)

Seat `crates/repark-core/src/session/df_guards/empty_sets.rs::DropEmptyInputSets`, an optimizer rule right after
`KeepConstantKeys`, seated only when `SessionExtension::drops_empty_input_sets()` is `true` (the Spark extension). An
`Aggregate` whose grouping set holds `()` is kept under a row count `> 0` (`constant_keys.rs::row_count`) and a
projection back to its schema. Design: [empty_sets/map.md](../../../../crates/repark-core/src/session/df_guards/empty_sets/map.md);
evidence: [task/wo/gset-empty-1/](../../../wo/gset-empty-1/). Measured against main `855555b49`, Spark 4.1.2:

| corpus | cells | moved onto Spark | moved off |
|---|---:|---:|---:|
| the step 0 grid, 8 sessions | 5,163 | 2,140 (every `()`-row cell) | 0 |
| its writes, read back on Spark | 816 | 416 | 0 |
| the native door | 786 | 0 (unchanged, by the owner's word)* | 0 |
| GROUPBY-CONST-EMPTY-1's grid | 1,904 | 171 (every GSET-EMPTY cell; 766 TARGET still equal) | 0 |
| the Spark-door scoreboard | 16,645 | 15 (EQUAL 9,223 to 9,238) | 0 |

\* The grid's unordered `LIMIT 5` over a `CUBE` answers any 5 of 13 groups on both engines; its cells change subset
between runs (main's own native door did so once in four re-runs) and are not counted. Every other native cell is
unchanged; the native door never seats the rule. Cost on 1,000,000 rows: `ROLLUP` 0.98×, `CUBE` 1.12×, `GROUPING SETS ((k), ())` 1.09×, `ORDER BY …
LIMIT` 1.02× (a filter and a projection above the final aggregate, and an added `count(1)` where no plain count is
there to reuse).

## What stays

- **The native door keeps DataFusion's SQL-standard row** (the owner's word, 2026-11-30): `repark.sql("SELECT count(*)
  … WHERE <none> GROUP BY ROLLUP(id)")` answers `[[0]]` where Spark answers no row.
- **`INSERT OVERWRITE` of an empty-source `ROLLUP` with a constant column** (`SELECT DATE'2024-06-15' AS d, count(*) …
  GROUP BY ROLLUP(id)`) no longer stores main's `[2024-06-15, 0]`: the empty-source overwrite guard (P5C1-Q-001 /
  O4-C2-Q-001) now refuses it and keeps the prior rows, where Spark empties the table. It is the guard of
  GROUPBY-CONST-EMPTY-1's 32 cells, not this seat. `INSERT INTO` from the same source stores no row, as Spark does.
- **`max_passes = 1` with ANSI on keeps the division error**: an outer `1 / count(*)` (or `10 / n`) over the phantom `()` row still raises `DIVIDE_BY_ZERO`, as on main, because the physical filter puts the parent's condition before `count > 0`. At the default `max_passes` the cell answers no row, as Spark does.
