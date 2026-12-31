# LAZY-CACHE-DOUBLE-FILL-1 — two first readers of an unfilled cache compute the frame twice

**Rating: proposed S3, a cost (the review's rating for F7; proposed for the orchestrator, not yet rated by the
owner).** Both readers answer right; the frame's work is done twice.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1737 at `935dbf632`, findings F7, F8 and F10
(`review/1737-935dbf632.md` in the orchestrator's plan folder). **Measured:** by the review on the base and head
wheels of #1737; again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`. Spark was not
run: a count of Python UDF calls has no Spark side here. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A frame `spark.range(80000).select(plus(F.col("id")))` with a Python UDF that counts its calls, `.cache()`, then two
threads read `agg(F.sum("y"))` at once, then a third read:

| | the review (base and head of #1737) | `staging` `b305724ef` (2026-12-31) |
|---|---|---|
| UDF calls for the two first readers | 160,000 | 160,000 |
| both answers | right | right (3,200,040,000 each) |
| UDF calls of the third read | 0 | 0 |

## What else the review left, by reading

- F8 (S4), no test of the fill's work-stealing switch: closed on `staging`, which holds
  `the_fill_reads_every_partition_with_file_work_stealing_off`
  (`crates/repark-core/src/session/temp_views/lazy_cache/tests.rs:448`).
- F10 (S4, not reached): `restore_needs` (`crates/repark-core/src/nlj_build_reset.rs:262`) still calls
  `.satisfaction(required, child.equivalence_properties(), true)` (line 285), which accepts a subset satisfaction
  where DataFusion refuses one for a partitioned hash join; no cell reached it.

## Repair

Trace the first two readers through the fill (`fill_context`, `lazy_cache.rs:655`). Proof: 80,000 UDF calls for two
concurrent first readers, both answers right, and the third read still 0 calls.

Up: [map.md](map.md).
