# UNPERSIST-CLAIM-RESIDUE-1 — a claim the main thread makes during `atexit` reads as dead, and an unpersist's cleanup can remove another walker's claim

**Rating: proposed S3, by reading (the records agent's proposal for the orchestrator; the hand-back rates nothing;
not rated by the owner).** No answer is wrong; a frame can be unpersisted twice, or a caller may not wait for the
unpersist it should wait for.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`). **Found by:** the closing round of #1743
(`handback/st4.md` in the orchestrator's plan folder, "What is left", the first two items), by reading. The register's
entry for #1743 (`docs/spark-sql-iceberg-parity.md`, the residue paragraph near line 8747) records the first item;
no card records either. **Measured:** not measured; read again on 2026-12-31 by the records agent in `staging`
`b305724ef` (#1743 merged).

**Status:** open, not dispatched.

## Finding, by reading

In `python/repark/src/repark/spark/catalog_surface.py` on `staging` `b305724ef`:

1. **A claim made during `atexit` reads as dead.** `_claimed_by_a_live_thread` (line 361) counts a claim only when
   its thread `is_alive()` (line 362). While `atexit` handlers run, the main thread reads as not alive, so its claim
   counts as no claim, it is removed, and another thread may unpersist the same frame a second time, as `staging` did
   before #1743.
2. **The cleanup pops by key, not by claim.** A claim whose thread `threading` did not start (`threading._DummyThread`)
   is removed by the next walker (line 362 onward). That thread's `finally` then runs `pending.pop(frame, None)`
   (line 318), which removes whatever claim the frame holds, the new walker's included. ST4: harmless when the first
   unpersist succeeded; when it raised, an asker may not wait for the second walker.

## Repair

ST4's proposal: a compare-and-pop in that `finally` (pop only if `pending.get(frame) is claim`), two lines on the main
path, and a liveness rule that holds during `atexit`. Proof: a test per item, the second with an unpersist that
raises.

Up: [map.md](map.md).
