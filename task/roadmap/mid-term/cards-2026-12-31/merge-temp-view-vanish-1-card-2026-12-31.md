# MERGE-TEMP-VIEW-VANISH-1 — a temporary view dropped between the Spark door's existence check and the statement's first lookup is "not found", where Spark answers

**Rating: proposed S3 (the review rated N3 S2; the orchestrator proposes S3 because the refusal appears only under a
thread race; not yet rated by the owner).** A refusal under a race; no wrong row was seen.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1734 at `e1113dc65`, finding N3
(`review/1734-e1113dc65.md` in the orchestrator's plan folder). **Measured:** by the review (head of #1734 5 of 40
refused, base 17 of 40, Spark 4.1.2 0 of 10); again on 2026-12-31 by the records agent on the CI wheel of `staging`
`b305724ef`, with a cell of its own. Spark was not run today. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

Under `USE hc.rg`, `src` is an Iceberg table and, half the time, a frame view that another thread creates and drops
10 ms apart. The statement is `MERGE INTO tgt t USING src ON t.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v
WHEN NOT MATCHED THEN INSERT *`.

| build | answered | refused "not found" |
|---|---|---|
| Spark 4.1.2 (the review) | 10 of 10 | 0 |
| head of #1734 (the review) | 35 of 40 | 5 |
| `staging` `b305724ef` (2026-12-31) | 38 of 40 | 2: `Error during planning: table 'datafusion.public.src' not found` |

Spark resolves the name once: the catalog table when the view is absent, the view when it is present.

## Cause, by the review's reading

The Spark door checks that the temporary view exists before the statement's pin opens (`home_ref_if_exists` →
`table_exist`, `crates/repark-core/src/session/temp_views.rs`). If the view is dropped before the first lookup inside
the pin, the registry's `resolve` finds nothing, the miss is not kept, and the statement refuses.

## Repair

Resolve the name once for the statement and keep the answer, a miss that fell through to the catalog table included.
Proof: this cell at 40 of 40 answered, and no name that resolved once turns "not found" inside the statement.

Up: [map.md](map.md).
