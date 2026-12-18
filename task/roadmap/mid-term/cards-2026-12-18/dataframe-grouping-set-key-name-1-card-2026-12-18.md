# DATAFRAME-GROUPING-SET-KEY-NAME-1 — DataFrame `rollup`, `cube` and `groupingSets` named their key columns unlike Spark

**Rating: S1 (owner, 2026-12-18).** A `saveAsTable` after one of the three methods stored a table whose column
names differ from Spark's.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 by the
orchestrator, a 16-case probe on Spark 4.1.2 with Iceberg 1.11.0, on the products of main `1d873bf69` and of
unit WR2.

**Status:** fixed on main by #1620 (2026-12-18). v1.5.11 has the defect.

## Finding

On v1.5.11 and on main before #1620:

- an expression key was named by RePark's internal text over a scratch view, with a random part in the name
  (`df.rollup(F.col("k") + F.col("v"))`);
- an alias was dropped: `df.rollup(F.col("k").alias("m"))` named the key `k` where Spark names it `m`;
- `saveAsTable` stored those names.

2 of the 16 cases equalled Spark in names, types and rows.

## What #1620 does

The three methods give each key the name the frame's own `select` gives the same Column. 13 of the 16 cases equal
Spark, the three `saveAsTable` cases among them. The three left are an expression with no alias, which today's
route names unlike Spark under a plain `groupBy` and on the SQL door as well:
[UNALIASED-CAST-NAME-1](../cards-2026-12-15/unaliased-cast-name-1-card-2026-12-15.md) and
[SQL-FUNC-COLUMN-NAME-1](../cards-2026-11-30/sql-func-column-name-1-card-2026-11-30.md).

Up: [map.md](map.md).
