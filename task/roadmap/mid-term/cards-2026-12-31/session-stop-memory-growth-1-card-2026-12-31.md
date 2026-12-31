# SESSION-STOP-MEMORY-GROWTH-1 — stopping a session and building a new one in the same process keeps memory and slows later statements

**Rating: proposed S3, a cost (the review's rating for N5; proposed for the orchestrator, not yet rated by the
owner).** Every answer is right.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1734 at `e1113dc65`, finding N5 and section 5
(`review/1734-e1113dc65.md` in the orchestrator's plan folder). **Measured:** by the review on release wheels through
the timing slot; the memory again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, with a
cell of its own and no timing. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

The review's cell `cycles200`: 200 cycles of `spark.stop()`, `getOrCreate()` and one small MERGE through a second
catalog name on the same warehouse, 6 pairs at 16 processors. The MERGE took 69.3 ms over the first 20 cycles and
117.5 ms over the last 20 on its base (× 1.696), the same on the head; the process grew 650 to 696 MB over
the 200 cycles (about 0.23 MB a cycle).

On 2026-12-31, the same kind of cell (Hadoop catalogs `hc` and `hc2` on one warehouse, a one-row MERGE through `hc2`
each cycle, the table right at the end):

| cycle | 0 | 1 | 10 | 50 | 100 | 150 | 199 |
|---|---|---|---|---|---|---|---|
| resident memory, MB | 282 | 294 | 358 | 411 | 436 | 491 | 486 |

About 204 MB over 200 cycles on the CI wheel. Not timed today.

## Repair

Trace what a stopped session leaves in the process (catalogs, caches, runtimes). Proof: growth over 200 cycles near
zero, and the late MERGE time equal to the early one within the run-to-run spread.

Up: [map.md](map.md).
