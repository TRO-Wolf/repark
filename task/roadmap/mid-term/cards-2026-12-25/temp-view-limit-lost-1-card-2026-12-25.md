# TEMP-VIEW-LIMIT-LOST-1 — a temporary view made by SQL returns more rows than its `LIMIT`; a CTAS and a MERGE from it store them

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A temporary view made by `CREATE TEMP VIEW
… AS …` whose query holds a `LIMIT` gives the statement that reads it up to that many rows from each partition of
the table's files instead of that many rows in all, with no error, when the reading statement sorts, filters,
counts or joins. A `CREATE TABLE … AS SELECT` from the view stores those rows, and a MERGE that uses the view
changes rows the view does not hold. The published 1.5.13 has it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the unit that repaired
MERGE-SOURCE-NULL-ORDER-1 (#1723 names it as left over). **Measured:** 2026-12-25 by the orchestrator on the 1.5.13
from PyPI, on the third candidate (`416f7a286`) and on the hosted wheel of #1718 at `0a23de677` (the product code
of `staging` on that day), against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live. Raw outputs are outside the
tree, in the orchestrator's plan folder (`results/temp-view-limit`).

**Status:** open. A repair unit is briefed for a building seat.

## Finding

On a table of four rows (ids 1 to 4) in two data files of 3 rows and 1 row:

| View query | Read | Spark | RePark |
|---|---|---|---|
| `SELECT id FROM t ORDER BY id DESC LIMIT 2` | `SELECT * FROM v ORDER BY 1` | 3, 4 | 2, 3, 4 |
| `SELECT k, count(*) AS c FROM t GROUP BY k ORDER BY c DESC, k LIMIT 2` | `SELECT count(*) FROM v` | 2 | 4 |
| `SELECT id FROM (SELECT id FROM t ORDER BY id DESC LIMIT 2) s WHERE id > 0` | `SELECT count(*) FROM v` | 2 | 3 |
| `SELECT id FROM t LIMIT 2` | `SELECT * FROM v` | two rows | three rows in 12 of 15 runs (five runs of each of the three builds) |
| `SELECT id FROM t ORDER BY id DESC LIMIT 2 OFFSET 1` | `SELECT * FROM v ORDER BY 1` | 2, 3 | 1, 2 in some runs |
| `SELECT id FROM t ORDER BY id DESC LIMIT 2` | `CREATE TABLE s USING iceberg AS SELECT * FROM v ORDER BY 1` | stores 3, 4 | stores 2, 3, 4 |

Over the same rows in four files the first read answers all four rows. A MERGE with the first view as its source
(`MERGE INTO t USING v s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = 1`) updates three rows.

## The measurement

Two tables of four rows, one of two data files and one of four; five view queries with `LIMIT 2`; eight ways to
make the relation (a temporary view by SQL, a global temporary view, a view from a frame made by SQL, a view from
a frame made by DataFrame calls, a persistent view, a cached frame, a CTE and an inline subquery); seven reads
(`SELECT *`, with an `ORDER BY`, with a `WHERE`, `count(*)`, the count of a cross join, the DataFrame API's
`orderBy`, and a CTAS with an `ORDER BY`). Spark answers all 560 cells, and every relation holds two rows. RePark refuses `CREATE
GLOBAL TEMPORARY VIEW` by name at each of its 10 views (their 70 cells are not run) and fails 10 cells for a cause that
[CTE-TEMP-VIEW-PRECEDENCE-1](../cte-temp-view-precedence-1-card-2026-10-01.md) records (a CTAS whose query starts
with a `WITH` clause). Five runs of each build, the 70 cells of the temporary view made by SQL:

| Build | wrong in every run | wrong in some runs | right in every run |
|---|---|---|---|
| 1.5.13 from PyPI | 35 | 6 | 29 |
| the third candidate, `416f7a286` | 36 | 6 | 28 |
| the hosted wheel of #1718, `0a23de677` | 37 | 4 | 29 |

The cells that move between runs are those of the query with an `OFFSET` and of the plain `LIMIT`. The other 410
answered cells of each run (the views from frames, persistent views, cached frames, CTEs and subqueries) held no
wrong answer in any run. By read, in the first run on the hosted wheel of #1718: `SELECT *` 2 of 10, with an
`ORDER BY` 10 of 10, with a `WHERE` 2 of 10, `count(*)` 4 of 10, the count of a cross join 4 of 10, the DataFrame
API's `orderBy` 10 of 10, CTAS 9 of 10.

## The cause, by reading and by the plans

The provider of such a view (`ReplanningTempView`, `crates/repark-spark/src/view_ddl/temp_view.rs`) plans the
view's text again at each read, because Spark resolves a temporary view again at each read, and hands the reader a
physical plan that the optimizer has already been through. The reading statement is then optimized as a whole,
and that second pass replaces the merge of partitions that carried the limit: under an outer sort the plan
becomes a merge over a sort of each partition over the top-2 of each partition. A view made from a frame
(`FrameView`, `view_ddl/frame_settings.rs`) hands over its logical plan and is optimized once. Both providers have
a second road that also hands over a planned plan, taken when the view was made under other settings than the
reader's; it was not measured. Which optimizer rule drops the limit under a filter, a count and a plain read is
not traced.

## Until it is repaired

A view made with `spark.sql("…").createOrReplaceTempView("v")`, a `WITH` clause, a subquery and a persistent view
held no wrong answer in any run. A `CREATE TABLE … AS` whose query starts with the `WITH` clause fails, for the
cause named above; with that query in parentheses it stores Spark's rows.

## Repair

Briefed as a build unit. It measures the class first (files, sources, view queries, reads, writes, and a view made
under other settings than the reader's), names the rule, and repairs every seat where a planned physical plan is
handed to a statement that is optimized again: by giving the reader the view's logical plan, or by making the
planned plan safe from the second pass. Turning an optimizer rule off for the session is not the repair. Proof:
rows stored and read back by Spark, pins recorded from live Spark, and reads of a view within 3 % of their time.

Up: [map.md](map.md).
