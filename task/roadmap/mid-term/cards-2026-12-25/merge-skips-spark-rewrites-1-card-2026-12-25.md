# MERGE-SKIPS-SPARK-REWRITES-1 — a SQL MERGE does not get the rewrites the Spark door gives other statements; a number as RANGE bound over a DATE key in its source stores other rows than Spark

**Rating: proposed S2 (the orchestrator; not yet rated by the owner; the independent reviewer who found it
called it S0).** A SQL `MERGE` whose USING query holds a window with a bare number as its RANGE bound over a DATE
key stores other rows than Spark, with no error. Three more forms that Spark answers fail in a SQL MERGE. The
same queries are right as a SELECT, as an INSERT … SELECT, as a CTAS and through `mergeInto`. The published
1.5.13 has it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1723, on its own tables. **Measured:** 2026-12-25 by the orchestrator, on its own table of eight rows written by
two INSERT statements, on the 1.5.13 from PyPI and on the hosted wheel of #1723 (`1862d922f`), whose product code is
`staging`'s since #1723 merged, against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live, session zone UTC. Raw outputs are
outside the tree, in the orchestrator's plan folder (`results/merge-source-rewrites`).

**Status:** open. A unit that measures the whole class is ordered; the build follows it.

## Finding

Five queries, each in six positions, and two expressions in two more: 34 cells. Spark answers all 34. The two
RePark builds give the same verdict in every cell: 22 equal Spark, 2 store other rows, 10 fail.

| Query | SELECT | INSERT … SELECT | CTAS | MERGE source, UPDATE arm | MERGE source, INSERT arm | `mergeInto` | MERGE SET | MERGE WHEN condition |
|---|---|---|---|---|---|---|---|---|
| `count(*) OVER (ORDER BY d RANGE BETWEEN 40 PRECEDING AND CURRENT ROW)`, `d` a DATE | equal | equal | equal | **other rows** | **other rows** | equal | | |
| the same with `INTERVAL 30 DAYS PRECEDING` | equal | equal | equal | fails | fails | equal | | |
| `CAST(b AS BINARY)` | equal | equal | equal | fails | fails | equal | fails | fails |
| `timestampdiff(DAY, ts, …)` | equal | equal | equal | fails | fails | equal | fails | fails |
| control: the count over `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` | equal | equal | equal | equal | equal | equal | | |

- **Other rows.** Spark counts the rows of the 40 days before each date and stores (1, 1), (2, 2), (3, 3), (4, 1),
  (5, 2), (6, 3), (7, 4), (8, 3). The MERGE stores (1, 1), (2, 2) … (8, 8): every earlier row is counted, so the
  bound is not read as 40 days.
- **Fails.** The interval bound gives `INTERVAL expression cannot be Value(…)`, the cast
  `Unsupported SQL type BINARY`, and `timestampdiff(DAY, …)` `Schema error: No field named day`.

The reviewer's cells add one more: with `ORDER BY d DESC` the MERGE and RePark's own SELECT store and return
different rows. That form was not compared with Spark.

## Cause, by reading

The Spark door rewrites a statement before DataFusion plans it. The rewrites live in two functions of
`crates/repark-spark/src/spark_ast.rs`, `apply_pregate_rewrites_before_identity_dml` and
`apply_pregate_rewrites_after_identity_dml`, and in a restating of temporal RANGE bounds after planning
(`conform_temporal_range_frames`). They run on the passthrough, and in three probes that judge the types of a
statement. A MERGE does not take the passthrough: the router parses it (`spark_ast::parse_routed`, which of
these rewrites applies one, the placement of NULLs, since #1723) and
`crates/repark-spark/src/merge.rs` lowers it to text that the Iceberg crate plans.

So the class is every rewrite of that list, not only the three measured: the cast gate and the rewrite of casts to
BINARY, the rewrite of bare datetime units, the quoting of interval RANGE bounds, the restating of bare bounds as
days and of interval bounds as numbers, the grouping by a time window, the lowering of Spark keywords, the
nullary calls, the sort-key projection, and the refusals of a collation, of a declared function and of a subquery
predicate in DML. One rewrite of the list a MERGE has by a road of its own: `merge.rs` lowers empty `map()` calls
and casts to a nanosecond timestamp before it runs. Which of the others a MERGE gets by another road is not
measured. Whether an UPDATE, a DELETE or another statement that the router runs
itself misses them is not measured either.

## Until it is repaired

Write the query's rows into a table first and MERGE from that table (the CTAS is right in all five queries), or
run the MERGE through `mergeInto` on the DataFrame of the query (right in all five).

## Repair

Two units. The first builds nothing: for each rewrite of the list it writes a statement that needs it, runs it in
every part of a MERGE (the source, the ON condition, the WHEN conditions, the assignments, the inserted values)
and in every other statement the router runs without the passthrough, against live Spark, and reports the cells
that differ. The second seats the rewrites once, where the router parses, so that no kind of statement goes
around them, and pins the answers recorded from Spark. It also gives back the user's own text to the error
messages that quote the statement, which #1723 changed (see
[MERGE-SOURCE-NULL-ORDER-1](merge-source-null-order-1-card-2026-12-25.md)).

Up: [map.md](map.md).
