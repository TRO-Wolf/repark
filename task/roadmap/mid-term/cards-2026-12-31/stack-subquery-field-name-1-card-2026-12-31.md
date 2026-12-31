# STACK-SUBQUERY-FIELD-NAME-1 — `stack` inside a derived table refuses on a schema error

**Rating: proposed S2 (the review's rating for R5 as a whole; proposed for the orchestrator, not yet rated by the
owner).** A refusal of a statement Spark answers, with no wrong answer.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1735 at `96d719f7d`, finding R5
(`review/1735-96d719f7d.md` in the orchestrator's plan folder), while building cells. **Measured:** by the review on
`staging` `7510a01e2` and the head of #1735; again on 2026-12-31 by the records agent on the CI wheel of `staging`
`b305724ef`, against Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A temporary view `u5m (id INT, a INT, b INT, c INT)` of two rows, on 2026-12-31:

| statement | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `SELECT * FROM (SELECT id, stack(3, 'a', a, 'b', b, 'c', c) FROM u5m) LIMIT 1` | `(1, 'a', 10)` | `spark_integer_overflow caused by Schema error: No field named datafusion.public.u5m.id. Did you mean 'id'?` |
| the inner select alone, its columns | `id, col0, col1` | `id, col0, col1` |

The review's note that `stack`'s columns were named `stack(Int64(3),…)` no longer holds: the inner columns are
Spark's. The refusal is in the derived table.

R5's three other refusals are recorded elsewhere: a SQL temporary view over a frame view of a `createDataFrame` or
cached frame in [TEMP-VIEW-OVER-CDF-VIEW-1](../temp-view-over-cdf-view-1-card-2026-11-16.md) (updated today), the
correlated non-equality scalar subquery in
[SCALAR-SUBQUERY-NON-EQUI-1](../cards-2026-11-19/scalar-subquery-non-equi-1-card-2026-11-20.md) (updated today), and
a global temporary view in the register row EX-DF-2 (`docs/spark-sql-iceberg-parity.md`).

## Repair

Measure with and without the derived table and the `LIMIT` to place the refusal, then make the outer `SELECT *` read
the inner `id`. Proof: Spark's row, and the existing `stack` pins (`test_fnp_9_collections_json.py`, PERF-UNPIVOT-1)
unchanged.

Up: [map.md](map.md).
