# JOIN-AGG-QUALIFIED-COLUMN-1 — `agg(F.sum(F.col("b.id")))` after a join of aliased frames refuses `No field named b.id`

**Rating: proposed S2 (the records agent's proposal for the orchestrator; the hand-back rates nothing; not rated by
the owner).** An error on an ordinary DataFrame statement that Spark answers, with no wrong answer.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** unit AL1's timing kit (`handback/al1.md` in the orchestrator's plan
folder, "Found on the way, not this unit's"; the same on its base and head). **Measured:** on 2026-12-31 by the
records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

```python
a = spark.range(5).alias("a"); b = spark.range(5).alias("b")
j = a.join(b, F.col("a.id") == F.col("b.id"))
j.agg(F.sum(F.col("b.id"))).collect()
```

- Spark 4.1.2: `[(10,)]`.
- `staging` `b305724ef`: `AnalysisException: Schema error: No field named b.id. Valid fields are
  a.__repark_l_<hex>_0_id, b.__repark_r_<hex>_1_id.`
- A select first answers on both: `j.select(F.col("b.id")).agg(F.sum(F.col("id")))` is `[(10,)]`.

Not measured: `groupBy(...).agg`, other aggregates, unaliased frames.

## Cause

Not traced. The valid field names in the text show the join's renamed columns, which the qualified name does not
reach inside an aggregate.

## Related records

- SPARK-DOOR-QUALIFIED-STAR-1 (this folder): qualified names after joins that both wheels refuse.
- [STRUCT-COMPARE-FAMILY-RESIDUE-1](../struct-compare-family-residue-1-card-2026-11-11.md), C1: `No field named l.s`
  after an alias join with a non-key condition.

Up: [map.md](map.md).
