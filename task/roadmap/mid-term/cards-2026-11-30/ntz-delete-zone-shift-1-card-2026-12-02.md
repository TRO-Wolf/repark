# Card NTZ-DELETE-ZONE-SHIFT-1: DELETE against a TIMESTAMP_NTZ cast matched the wall plus the session zone's offset

**Date:** 2026-12-02. **Filed and built by:** `claude-opus-5-5`, on the owner's Q1 ruling of 2026-12-02.

**Status:** built on `fix/ntz-delete-zone-shift-1`; the PR merges on a fresh verifier's PASS, green CI and 0 cells off
Spark (the owner's merge words of 2026-12-02).

**Rating:** S1, label-blocking. The owner's words, verbatim (2026-12-02, about 01:40Z, Q1):

> Q1. NTZ DELETE: S1 and label-blocking. Its own card and unit, at the seat
> you named, ahead of the __common_expr unit. Reach and bounds are measured:
>   - Trigger: DELETE, a TIMESTAMP_NTZ column, one of < <= = >= >, against
>     CAST(<text> AS TIMESTAMP_NTZ), the :: form, or
>     CAST(<date> AS TIMESTAMP_NTZ) + INTERVAL, in a New York session.
>     12 of 88 cells differ. In UTC, 0 of 58.
>   - With = a different row is deleted. With >= and > too few are deleted.
>     Compound AND and OR predicates differ too.
>   - Equal to Spark: a typed literal, bare text, to_timestamp_ntz, BETWEEN and
>     IN with the same cast, UPDATE, MERGE UPDATE, MERGE DELETE, TIMESTAMP and
>     DATE columns, copy-on-write, merge-on-read and days-partitioned tables.
>   - Reads with the same predicate: 72 cells in three zones, 0 wrong.
>   - pkg-main-36d4424d (before #1465) gives the same answers.
>   - No DELETE in the workload list has a cast in its predicate.
>   The unit starts at the cause. The verifier's grid comes before the build:
>   zones east and west of UTC, a daylight-saving day, the five operators,
>   compound predicates, days and hours partitions. The fix answers as Spark
>   does; it does not refuse.

## Divergence

In any session zone but UTC, `DELETE FROM t WHERE ntz <op> X` on a `TIMESTAMP_NTZ` column, with X written as
`CAST('<text>' AS TIMESTAMP_NTZ)`, `'<text>'::TIMESTAMP_NTZ`, `TRY_CAST(...)`, `CAST(DATE ... AS TIMESTAMP_NTZ) +
INTERVAL ...` or `CAST(...) - INTERVAL ...`, removed the rows matching X plus the zone's offset at X (New York +5 h in
winter, +4 h in summer; Tokyo -9 h; Kolkata -5 h 30 m), in every shape whose top is a binary operator (`<`, `<=`,
`=`, `>=`, `>`, `<>`, `AND`, `OR`, `NOT (...)` over one). The `SELECT` with the same predicate answered Spark's rows.
Silent wrong deletes: a different row with `=`, too few or too many with the ranges.

## Cause

`spark_ast::execute_passthrough_inner` handed the statement to the identity DML path (`try_execute_identity_dml`)
before `lower_spark_keywords` turned NTZ casts into the door's cast UDF. That path renders the `WHERE` text and runs
`SELECT _file, _pos FROM <scratch> WHERE <text>` through raw `ctx.sql`, where the type planner plans a native cast to
`Timestamp(us, None)` and the `spark_ltz_timestamp_cast` analyzer reads it as Spark's zoned `TIMESTAMP` cast: the
instant of the wall in the session zone, compared as a UTC wall. `BETWEEN` and `IN (list)` alone are not binary
operators and took the `Dml` path after lowering; `MERGE` lowers its casts before splitting; `UPDATE` takes the same
identity path but analyzes twice, which localizes both sides and cancels the offset. The full chain and the probes:
the builder's `cause.md` (hand-back bundle).

## Fix

`keyword_lower::delete_with_ntz_casts_lowered`, called first in `try_execute_identity_dml`, lowers the `CAST` /
`::` / `TRY_CAST` to `TIMESTAMP_NTZ` forms in a `DELETE`'s `WHERE` (subqueries included) to the same cast UDFs the
`SELECT` twin evaluates. Typed literals and `UPDATE` are unchanged; the fallback `Dml` path is unchanged.
Product: 38 lines added, 1 removed (band: up to 100). The same lowering reaches the identity `DELETE`s outside the
grid: with `spark.sql.caseSensitive=true`, and `DELETE ... WHERE id IN (SELECT ... WHERE ts >= CAST(...))` or
`WHERE ntz IN (SELECT ...)`; main deleted the shifted rows there and the head deletes Spark's (New York probe).

## Measured

The verifier's grid (1,804 cells, 902 per ANSI mode), Spark 4.1.2 with Iceberg 1.11.0, 2026-12-02:

| Class | Main `af531fab0` | Head |
|---|---|---|
| EQUAL | 880 | 1,764 |
| SILENT | 924 | 40 (the gap cells below) |
| Moved onto Spark / off Spark | | 884 / 0 |

ANSI on and off are identical on both sides (main 440 EQUAL and 462 SILENT per mode; head 882 and 20). No refusal
in either direction, no stored value outside the deleted set differs. `SILENT` on main and on the head, by axis
(main → head, of the axis's cells):

| Axis | Values |
|---|---|
| Zone | New York 380 → 40 of 632; Los Angeles 116 → 0 of 186; Tokyo 196 → 0 of 382; Kolkata 116 → 0 of 186; Sydney 116 → 0 of 186; UTC 0 → 0 of 232 |
| Operator | `<` 200 → 8 of 384; `<=`, `>=`, `>` 152 → 8 of 284 each; `=` 152 → 8 of 312; `<>` 40 → 0 of 96; `!=` 40 → 0 of 48; the `AND`, `OR`, `BETWEEN` and `IN` shapes (no single operator) 36 → 0 of 112 |
| Form | cast 424 → 40 of 672; `::` 160 → 0 of 200; date plus interval 220 → 0 of 244; minus interval 120 → 0 of 144; typed, bare text, `to_timestamp_ntz`, `make_timestamp_ntz`, the `TIMESTAMP` and `DATE` casts 0 → 0 |
| Table | copy-on-write 640 → 20 of 1,384; merge-on-read 40 → 0 of 84; `days` 44 → 0 of 76; `days` merge-on-read 40 → 0 of 60; `hours` 120 → 20 of 140; identity on another column 40 → 0 of 60 |

**Excepted by class: the 40 spring-forward gap cells** (`c0687-c0696`, `c0699-c0708`, `c1589-c1598`,
`c1601-c1610`): New York, `L` at 2024-03-10 02:00 or 02:30. The cast itself answers the wall plus one hour there, in
reads too ([NTZ-CAST-DST-GAP-1](../cards-2026-11-19/ntz-cast-dst-gap-1-card-2026-11-19.md)). On the head each of the 40 removes exactly the rows its own `SELECT` twin matches (40 of 40), and every one of those twins differs from Spark's `SELECT`; they stay `SILENT` until that card is fixed.

Facade: the 4 allow-listed failures only (50,002 cases). Spark-door scoreboard, all 51 lanes, main against the head: 16,645 comparable cells, 0 moved off, 0 moved on. Cost, 1,000,000 rows, six alternating runs per side: copy-on-write 1.005×, merge-on-read 1.039× with the cast; 0.972× and 1.027× with the typed literal (runs overlap). Pins: `python/repark/tests/writes/test_ntz_delete_zone_shift_1.py` (42 Spark cells), Rust tests in `keyword_lower/ntz_cast_lower.rs` and `tests/ntz_door.rs`; three mutants, each red. Evidence: [task/wo/ntz-delete-zone-shift-1/](../../../wo/ntz-delete-zone-shift-1/).

## Card lines

- `UPDATE ... WHERE ntz <op> CAST('<text>' AS TIMESTAMP_NTZ)` shares the identity path and compares in instant space
  (both sides localized), which is not one-to-one on a spring-forward day: in New York, `UPDATE ... WHERE ntz =
  CAST('2024-03-10 03:30:00' AS TIMESTAMP_NTZ)` updates the 02:30 and the 03:30 rows on main and on the head; Spark
  updates the 03:30 row only. Not rated; outside this unit's trigger.
- `EXPLAIN EXTENDED` refuses on the native door (S3).
- A `SELECT` with a cast NTZ literal is not pushed into the Iceberg scan (`IcebergTableScan ... predicate:[]`); the
  typed literal is.

## Correction and the fresh check (2026-12-02)

The card's facade and scoreboard were measured on the package `pkg-ntzdel-0d14af9e` (crates tree `360dd862`),
before the two merges of main. The fresh verifier's facade and scoreboard on the head `1270ed8d0` gave the same
verdict. The grid's main side is `af531fab0`; re-run on `5bc8993b9`, it answers identically (181 of 181 sampled
cells).

The fresh check (Claude Opus 5.5, high) passed with 0 class (a) findings: grid 884 cells onto Spark, 0 off, each of
the 40 gap cells deleting exactly its `SELECT` twin's rows; the unseen set 112 of 112 equal to Spark; its own
486-cell attack 0 off; the scoreboard 0 moved off. It merged as #1472.

Card lines (on the head, as on main, and unlike Spark):

- `DELETE ... WHERE id IN (SELECT ...) AND|OR <a cast comparison>`, and the same with `EXISTS (...) AND` and
  `NOT IN (...) AND`, refuse with "DELETE with a subquery in its WHERE clause is refused" where Spark answers
  (the known G3-E8 refusal).
- `DELETE ... WHERE CASE WHEN ... THEN <a cast comparison> ELSE <a cast comparison> END` refuses where Spark
  deletes.

## Related

- [NTZ-CAST-DST-GAP-1](../cards-2026-11-19/ntz-cast-dst-gap-1-card-2026-11-19.md) (S1 by class, not label-blocking, re-rated 2026-12-01): the cast's own
  spring-forward gap; its 2026-12-02 section records the 40 `DELETE` cells.

Up: [map.md](map.md).
