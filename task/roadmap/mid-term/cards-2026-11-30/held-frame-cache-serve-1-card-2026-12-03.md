# Card HELD-FRAME-CACHE-SERVE-1: a held bare frame refuses where Spark serves its cache

**Date:** 2026-12-03. **Filed by:** the unit 1b delta 2 builder (`claude-opus-5-5`), under the owner's ruling.

**Status:** filed, not dispatched. **Rating:** S2, after the label. The owner's words, Q1 of 2026-12-03, verbatim:

> - New card after the label, S2: HELD-FRAME-CACHE-SERVE-1, map Spark's
>   cache rules and answer the refused cells. Option (a) moves there.

## Divergence

ICE-HELD-FRAME-SNAPSHOT-1 unit 1b (PR #1471) refuses `writeTo` and `mergeInto` of a frame built only from a table
name or SQL text whose re-plan differs from the held plan, with `[UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN]`. Delta 2
deleted the cache exception (option (b) in its simplest form), so the refusal stands where Spark 4.1.2 serves the
held frame's rows from a cache that still matches. RePark stores nothing Spark does not store in these cells; it
refuses where Spark answers. Option (a), a rule that answers as Spark where Spark's cache serves, moves here.

## The cells (measured 2026-12-03 on `fced7761f`, against main `5bc8993b9` and the recorded Spark 4.1.2 answers)

Every cell below is `EQUAL` on main and refuses with `HELD_FRAME_REPLAN` on delta 2. In the re-check attack, 130 of
the 150 were `EQUAL` on the delta 1 head; 20 (the re-check verdict's F4, F5 and F6) already refused there.

**The re-check attack, 1,678 cells (UTC, both ANSI modes): 150 cells.**

| change between hold and write | cells |
|---|---|
| `ADD COLUMN`, no write after it | 28 |
| `INSERT`, then `ADD COLUMN` | 28 |
| a branch `INSERT`, then `ADD COLUMN` | 28 |
| a second frame re-caches the table, then `ADD COLUMN` | 28 |
| a reorder (`ALTER COLUMN c FIRST`) | 22 |
| a moved tag under a cached tag frame | 4 |
| a fast-forwarded branch under a cached branch frame | 4 |
| a DataFrame temp view rebuilt with the same rows in another order, or the same values retyped | 8 |

By cache form: `cache()` 52, `CACHE TABLE` 44 and a `CACHE TABLE` text 2, lazy `cache()` 18, `persist()` 18, an
uncached frame or text while another frame caches the table 8, the rebuilt temp view (no cache) 8.

**The first check's harness, 224 cells (both ANSI modes, `UTC` and `America/New_York`): 8 cells.** A cached frame
after a reorder (4) and a cached tag frame after a moved tag (4).

**Pinned:** 10 cells (5 shapes, both ANSI modes) in
`python/repark/tests/iceberg/held_frame/test_ice_held_frame_snapshot_1b_d1.py`, `SPARK_SERVES_ITS_CACHE_D1`: a
cached frame after a reorder alone and after `ADD COLUMN` alone, a cached tag frame after a moved tag, a cached text's
widened column under a by-name append, a `CACHE TABLE` text's reorder. The pin asserts the refusal; this card turns
it into Spark's answer.

## What the card does

Map Spark's cache rules for a re-planned bare frame (which cached plan a re-plan still matches after a column change,
a write, a re-cache, a moved tag or branch, a dropped cache; the measured rule of delta 1 in the work order's unit 1b
record is the starting point, and the re-check verdict's F1 to F3 show where it was wrong), then answer the refused
cells as Spark does without storing any row Spark does not store.

## Where it was measured

The re-check verifier's attack (839 shapes x both ANSI modes) and the first check's harness (56 shapes x both ANSI
modes x two zones), re-run on the delta 2 package; Fable's overlay of the same change gave the same answer in every
cell. Records: [../../../wo/ice-held-frame-snapshot-1/built/unit-1b.md](../../../wo/ice-held-frame-snapshot-1/built/unit-1b.md)
(delta 2) and `evidence/counts.json` (`delta2`).
