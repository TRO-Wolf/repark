# POOL-REFUSAL-REMEDY-LINE-MISSING-1 — a memory-pool refusal reached through `count()`, `show()` or a write carries no remedy line

**Rating: proposed S4 (the review's rating for F5; proposed for the orchestrator, not yet rated by the owner).** The
refusal is typed and right; the text a user reads lacks the line that says which setting to raise.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-29. **Found by:** the review of #1739 at `52d2fca2e`, finding F5 and the "What a user
sees" bullet of F1 (`review/1739-52d2fca2e.md` in the orchestrator's plan folder). **Measured:** by the review on the
hosted CI wheels of `4d13a80f9` and of #1739's merge; again on 2026-12-31 by the records agent on the CI wheel of
`staging` `b305724ef` (#1739 merged). Spark has no such pool. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

`SELECT a.id AS ai, b.id AS bi FROM A a RIGHT JOIN B b ON a.id < b.id AND b.id <= a.id + 2` over 50,000 ids in 16
Parquet files, 16 target partitions, `spark.conf.set("datafusion.runtime.memory_limit", …)` after start. Every
refusal names `NestedLoopJoinLoad[0]` and carries RePark's note "REPARK: the bounded memory pool refused this plan";
the remedy line ("REPARK: raise the FairSpillPool via SparkSession.builder.config('repark.memory.limit.gb', N) … or
spark.conf.set('datafusion.runtime.memory_limit', 'NG')") is present or not by road (2026-12-31):

| road | 128K | 8K |
|---|---|---|
| `toArrow()`, `collect()` | remedy | remedy |
| `count()` | none | none |
| `show()` | none | remedy |
| `CREATE TABLE … USING iceberg AS <the join>` | none | none |
| `CREATE TABLE … AS SELECT … UNION ALL <the join>` | none | none |

The review counts all 137 nested-loop refusals of its write forms (CTAS, INSERT, INSERT OVERWRITE, `create()`,
`append()`, `overwritePartitions()`, MERGE, UNION) without the remedy line, and `count()` on every join type.

## Repair

Give every road of a pool refusal the remedy line `collect()` carries, or rule which roads keep it short. Proof: the
table above with the line in each cell.

## Related records

- REFUSED-CTAS-UNION-EMPTY-DIRECTORY-1 (this folder): what the refused CTAS over UNION ALL leaves behind.

Up: [map.md](map.md).
