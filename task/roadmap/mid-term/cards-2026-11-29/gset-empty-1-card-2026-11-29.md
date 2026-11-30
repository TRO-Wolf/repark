# Card GSET-EMPTY-1: a grouping set holding `()` answers one row over an empty input

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29, verbatim: "GSET-EMPTY-1: card it now as S1 and label-blocking. It is its own unit after the date PRs. Its step 0 picks the seat and measures the native door's answer before any design."

**Status:** filed, not dispatched. Its own unit after DATE-STRING-PARSE-1 (#1449) and DATETIME-PATTERN-PARSE-1 (#1448).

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

## Not measured

The native door (`repark.sql()`), the seat, and the size. Step 0 measures the first two before any design.
