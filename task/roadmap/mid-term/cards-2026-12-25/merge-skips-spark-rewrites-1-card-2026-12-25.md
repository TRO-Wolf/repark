# MERGE-SKIPS-SPARK-REWRITES-1 — a MERGE, an UPDATE or DELETE with a predicate, an EXPLAIN and an expression given as text do not get the rewrites the Spark door gives other statements; a number as RANGE bound over a DATE key in a MERGE stores other rows than Spark

**Rating: proposed S2 (the orchestrator; not yet rated by the owner; the independent reviewer who found it
called it S0).** The Spark door rewrites a statement before it is planned, on one road only. A `MERGE`, an UPDATE
or a DELETE with a predicate, an EXPLAIN, `F.expr`, a string `filter` and the conditions and assignments of
`mergeInto` do not get those rewrites. Of 1,606 cells measured against live Spark, 348 are right as a SELECT and
wrong on one of these roads: 18 store other rows than Spark with no error (a window with a bare number as its
RANGE bound over a DATE key, in a MERGE), 242 fail where Spark answers, and 88 answer where Spark refuses, and
write on a write road. The published 1.5.13 has it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1723, on its own tables. **Measured:** 2026-12-25 by the orchestrator, on its own table of eight rows written by
two INSERT statements, on the 1.5.13 from PyPI and on the hosted wheel of #1723 (`1862d922f`), whose product code is
`staging`'s since #1723 merged, against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live, session zone UTC. Raw outputs are
outside the tree, in the orchestrator's plan folder (`results/merge-source-rewrites`). Then measured in full by a
unit that built nothing (`claude-opus-5-5`), 1,606 cells for each of three builds (`results/mr0`): the last section.

**Status:** open. The class is measured and the repair is designed; it is built when #1726 and the repair of the
error texts have merged.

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
different rows. The measuring unit compared that form and the `FOLLOWING` form with Spark: both store other rows
(last section).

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
and casts to a nanosecond timestamp before it runs. The last section holds the measurement of every rewrite on
every road.

## Until it is repaired

Write the query's rows into a table first and MERGE from that table (the CTAS is right in all five queries), or
run the MERGE through `mergeInto` on the DataFrame of the query (right in all five). `mergeInto` is right for its
source only: a condition or an assignment given to it as text (`F.expr`) misses the rewrites too.

## Repair

Decided by the orchestrator on 2026-12-25 from the measuring unit's designs. One shared entry holds the door's
rewrites, and every road calls it: a MERGE on its parsed statement, an UPDATE and a DELETE before the identity
path is tried, EXPLAIN on the statement it explains, and an expression given as text. The source of a MERGE is
planned as every query is, with the restating of frames that needs a plan, and handed over as a plan. A frame
with a bare number as bound inside a subquery that refers to the MERGE's own rows has no seat for the restating:
it is refused by name, never left storing other rows. Seating the rewrites where the router parses was weighed
and not chosen, by reading: a CTAS would then run them twice, and one of them refuses its own output. The unit is built when
#1726, which changes the same code, and the repair of the error texts have merged. The error texts are a unit
of their own (see [MERGE-SOURCE-NULL-ORDER-1](merge-source-null-order-1-card-2026-12-25.md)).

## Appended 2026-12-25: the whole class, measured

On a hosted wheel of the product code `staging` holds since #1723, on the wheel before #1723 and on the 1.5.13
from PyPI, against live Spark, in both ANSI modes: 1,606 cells for each build. A cell is in the class when the
statement is right as a SELECT and wrong on the road.

| Road | cells in the class |
|---|---|
| a MERGE: its source, and a scalar subquery in its SET | 92 |
| a MERGE: its ON condition, WHEN conditions, assignments and inserted values | 98 |
| an UPDATE or a DELETE with a predicate | 60 |
| EXPLAIN | 28 |
| `F.expr` and a string `filter` | 34 |
| the conditions and assignments of `mergeInto` | 36 |
| in all | 348 |

- **18 store other rows**, 9 in each ANSI mode: a bare number as RANGE bound over a DATE key, ascending,
  descending and `FOLLOWING`, in the source of a MERGE's UPDATE, in the source of its INSERT and in a scalar
  subquery of its SET. Ascending, Spark stores (1, 1), (2, 2), (3, 3), (4, 1), (5, 2), (6, 3), (7, 4), (8, 3) and
  RePark (1, 1) … (8, 8). Descending and `FOLLOWING`, Spark stores (1, 3), (2, 2), (3, 1), (4, 4), (5, 3), (6, 3),
  (7, 2), (8, 1) and RePark (1, 8) … (8, 1). Through the SET subquery Spark stores 4 + id and RePark 8 + id.
- **242 fail where Spark answers:** a cast to BINARY, `timestampdiff(DAY, …)` and `timestampadd(DAY, …)` with a bare
  unit, `RLIKE`, a cast of NULL to VOID, an empty `map()`, a frame bound written as an interval, and a sort key that
  is not selected.
- **88 answer where Spark refuses.** `timestampdiff('DAY', …)` with the unit in quotes and a bare `localtimestamp`
  answer, and they store in a MERGE and in an UPDATE (a DELETE deletes), where Spark refuses with
  `INVALID_PARAMETER_VALUE.DATETIME_UNIT` and `UNRESOLVED_COLUMN`. A bare number as bound over a TIMESTAMP key
  stores (1, 1) … (8, 8) in a MERGE where Spark refuses with `RANGE_FRAME_INVALID_TYPE`.
- The two ANSI modes give the same verdict in every cell of the class. The 1.5.13 and the wheel before #1723 give
  the same answer in all 1,606 cells. Spark read back the 2,055 tables RePark wrote as RePark reads them.
- **Right on every query of the class:** SELECT, every INSERT, CTAS, REPLACE TABLE AS, both kinds of view,
  `MERGE … USING` a temporary view, the source of `mergeInto`, `selectExpr`, and an UPDATE without a predicate.
  Beside the class, 156 cells are wrong on the SELECT road too (`ORDER BY ALL`, an aggregate's ORDER BY, a LATERAL
  subquery and an inverted RANGE frame over a DATE key); they are other defects.
- **Pins** recorded from live Spark: 552 cells, 342 for the defect (the class without its six cells of a lambda
  inside `F.expr`, which fail for another cause) and 210 controls. On the base wheel 0 of the 342 equal Spark and
  210 of the 210 controls do.
- **The native door** gets none of the Spark door's rewrites, on a read or on a write. That is how it behaves
  today, and it is not this card's.

Up: [map.md](map.md).
