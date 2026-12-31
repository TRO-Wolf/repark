# SPARK-DOOR-EXPR-SUBQUERY-RELATION-1 — a subquery inside a string `filter`, `F.expr` or `selectExpr` does not resolve relation names as `spark.sql` does

**Rating: proposed S2 (the review's rating for F4 and F1; proposed for the orchestrator, not yet rated by the
owner).** A refusal where Spark answers; before #1740 one alias case answered a wrong value.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** the review of #1740 at `78bb1b016`, findings F4, F1 and F3
(`review/1740-78bb1b016.md` in the orchestrator's plan folder). **Measured:** by the review on `staging` `dfeda8855`
and the head of #1740 (40 cells, base equal to head); again on 2026-12-31 by the records agent on the CI wheel of
`staging` `b305724ef`, against Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A temporary view `sv1` (x = 1, 5, 9), a Parquet table `pt_rec4` of the default namespace (x = 4), a frame `held`
(x = 3, 7), on 2026-12-31:

| call | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `held.filter("x > (SELECT min(x) FROM sv1)")` | `(3), (7)` | `Error during planning: table 'datafusion.public.sv1' not found` |
| `held.select(F.expr("(SELECT count(*) FROM sv1)"))` | `(3), (3)` | the same refusal |
| `held.selectExpr("(SELECT max(x) FROM sv1) AS m")` | `(9), (9)` | `(9), (9)` |
| `held.selectExpr("(SELECT max(x) FROM pt_rec4) AS m")` | `(4), (4)` | `… table 'datafusion.public.pt_rec4' not found` |
| `held.filter("x > (SELECT min(x) FROM pt_rec4)")` | `(7)` | the same refusal |
| `spark.sql("SELECT (SELECT max(x) FROM pt_rec4), (SELECT min(x) FROM sv1)")` | `(4, 1)` | `(4, 1)` |

The review's count: Spark answers 32 of its 40 cells, the head refuses 18 of them (`filter` 8, `F.expr` 8,
`selectExpr` 2). Its F1, statement 322 (`t1.alias("it").selectExpr("it.x", "(SELECT max(x) FROM it) AS m")` with an
Iceberg table `it` in the current namespace `hc.db`): Spark `m = 6`, the base before #1740 `m = 11` from the alias's
registration (wrong), the head the refusal.

## Cause

Not traced. The subquery of a string `filter` and of `F.expr` reads no relation; that of `selectExpr` resolves a bare
name only in `datafusion.public`, an internal namespace.

## Related records

- [FILTER-STRING-NULL-ORDER-1](../filter-string-null-order-1-card-2026-11-13.md), lines 99 to 103: names inside a
  string predicate's subquery are not found, in passing, with no counts and no `selectExpr`.
- [SCALAR-SUBQUERY-EMPTY-NULL-1](../cards-2026-11-23/scalar-subquery-empty-null-1-card-2026-11-23.md), line 44:
  catalog tables inside `F.expr` and `filter(str)` (5 cells).
- SPARK-DOOR-MISSING-RELATION-CLASS-1 (this folder): the text and class of these refusals.

Up: [map.md](map.md).
