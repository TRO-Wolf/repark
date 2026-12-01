# Card RAND-SHARED-VALUE-1: two rand() calls in one row share one value on main, where Spark draws each independently

**Date:** 2026-11-16. **Filed by:** the records clerk (`claude-haiku-5-5`), from Fable's simplifier audit of 2026-11-16 (difference 8). Measured before #1341 and #1345, on main's package `pkg-ddu1-7b21bde3` against Spark 4.1.2. The sweep re-run on main `e50ed17f` does not cover this audit cell; it was not re-measured on that main.

**Status:** ruled 2026-11-16, not dispatched; label-blocking. Queued after DATE-PART-SESSION-ZONE-1 and TINYINT-SMALLINT-ARITH-ANSI-1.

**Severity:** S1, label-blocking, ruled 2026-11-16. A silent wrong answer on a plain query shape.

Ruled 2026-11-16 ("Merge those and defaults."): S1, label-blocking; in the order after DATE-PART-SESSION-ZONE-1 and TINYINT-SMALLINT-ARITH-ANSI-1, ahead of DATAFUSION-SIMPLIFIER-UPSTREAM-1.

## Finding

On main, `rand() AS x, rand() AS y` gives the same value in both columns of every row. Spark draws two independent values. A conjunction of two `rand()` predicates keeps the wrong fraction of rows as well: on main about half, where two independent draws keep about a quarter.

## Measured

ANSI on, from the audit's recorded outputs. The count is over 100 rows.

| cell | Spark 4.1.2 | main |
|---|---|---|
| rows with `x = y`, `rand() AS x, rand() AS y` over 100 rows | 0 | 100 |

The conjunction figure is the audit report's: `rand() < 0.5 AND rand() < 0.5` over 1,000 rows kept 503 rows on main, where independent draws keep about 250. The audit's v2 case that holds this figure has no saved output in its check folder.

Reproduction, with `<scratchpad>` the Fable audit scratch folder (not committed):
`python3 <scratchpad>/audit/check/verify.py repark true`, and the same with `spark`; the case `rand_pair`.

## Not yet known

The seat. Not diagnosed. The non-determinism refusals in joins (`v1-5-4-release-notes-2026-10-10`) are a refusal class, not this sharing.

**Label (the owner, 2026-12-01, the re-rating):** not label-blocking; the S1 rating stays. Reason: [the workload re-rating](../../../wo/ice-v2-flat-aws-label-1/design/rerating-2026-12-01.md), section "Ruled".

Up: [map.md](map.md).
