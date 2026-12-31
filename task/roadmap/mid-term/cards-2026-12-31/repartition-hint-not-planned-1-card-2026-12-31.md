# REPARTITION-HINT-NOT-PLANNED-1 — the `REPARTITION(n)` hint is not planned

**Rating: proposed S3 (the review's rating for F4; proposed for the orchestrator, not yet rated by the owner).** The
answer is right; the plan holds no repartition into `n` partitions, so a write from it does not get the partitions the
user asked for.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** the review of #1741 at `9aa4933c3`, finding F4
(`review/1741-9aa4933c3.md` in the orchestrator's plan folder). **Measured:** by the review on `staging` `dfeda8855`
and the head of #1741; again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against
Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

Over a 4-file Parquet view `S4` (4,000 rows), `EXPLAIN SELECT /*+ REPARTITION(4) */ id, x, g, s FROM S4 WHERE g = 2`:

| | plan | `count(*)` of the statement |
|---|---|---|
| Spark 4.1.2 | `Exchange RoundRobinPartitioning(4), REPARTITION_BY_NUM` above the filter | 1,000 |
| `staging` `b305724ef` | `FilterExec` over `RepartitionExec: partitioning=RoundRobinBatch(26)` over the scan; no 4-way node | 1,000 |

The review saw no repartition at all over Iceberg. Not measured: `COALESCE`, `REBALANCE`, `REPARTITION_BY_RANGE`, the
hint through a view, the number of files a write from it makes.

## Related records

- [SPARK-DISTRIBUTE-BY-1](../spark-distribute-by-1-card-2026-11-12.md): `DISTRIBUTE BY` refuses; the typed
  `repartition(4, 'd')` leaves no `Repartition` node in the optimized plan.

Up: [map.md](map.md).
