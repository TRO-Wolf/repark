# SPARK-DOOR-STRUCT-FIELD-FILTER-1 — an aggregate `FILTER (WHERE st.b)` on a BOOLEAN struct field fails through `F.expr` on the Spark door

**Rating: proposed S2 (the review's rating for O2; proposed for the orchestrator, not yet rated by the owner).** A
refusal where Spark and the native door answer, with no wrong answer.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`). **Found by:** the review of #1745 at
`b2880fcad`, finding O2 (`review/1745-b2880fcad.md` in the orchestrator's plan folder: "27 cells per run where Spark
answers"), carried as a card owed by unit WD6 (`handback/wd6.md`, section 11, item 1; `staging` equal to the head on
both wheels). **Measured:** on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against Spark
4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

`v INT, st STRUCT<b: BOOLEAN>` = `(1, true), (2, false), (3, true)`, as a `createDataFrame` view and as a Parquet file,
on 2026-12-31:

| form | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `frame.select(F.expr("sum(v) FILTER (WHERE st.b)"))` | `4` | `Optimizer rule 'optimize_projections' failed caused by Schema error: No field named st.b. Valid fields are …v, …st.` (both sources) |
| `SELECT sum(v) FILTER (WHERE st.b) AS f FROM <view>` | `4` | `4` (both sources) |

The review recorded the SQL form failing too, with `Optimizer rule 'push_down_leaf_projections' failed`, over its own
cells; that did not reproduce on these two sources today, and its source data was not traced.

## Repair

Resolve a struct field inside an aggregate's FILTER on the `F.expr` road as the SQL road does. Proof: the review's 27
cells answer as Spark, the SQL form included.

## Related records

- [DML-STRUCT-FIELD-1](../cards-2026-11-30/dml-struct-field-1-card-2026-12-03.md): `push_down_leaf_projections` met in
  DML over struct fields; another statement.

Up: [map.md](map.md).
