# GROUPING-SET-EQUAL-KEYS-1 — two spellings of one key in a grouping set answer rows unlike Spark's

**Rating: S0 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-18 by the reviewer of unit HS1 (`claude-opus-5-5`), as reads
under ANSI on and off, on Spark 4.1.2 with Iceberg 1.11.0, on the product of main `f00825b63` (v1.5.12).

**Status:** Open after #1630. [Local write reproduction](../../../../python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md) on both wheels.
The [local candidate](../../../../python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md#local-candidate)
refuses the measured failures. The owner approved temporary refusal on December 19.
Full Spark semantics, review and release verification remain open.

## Finding

Spark treats two grouping keys as one key when they are the same expression after its own normalisation. RePark
keeps them apart, so a grouping set that names the second spelling groups by a key Spark does not have.

`u (k INT, v INT)` = (1,10), (1,20), (NULL,10), (2,20), (3,NULL).
`SELECT nvl(k, 0) AS a, v, count(*) AS n FROM u GROUP BY GROUPING SETS ((nvl(k, 0)), (v), (coalesce(k, 0)))`:
Spark returns each `a` group twice; RePark returns it once and four rows with a NULL key.

Measured wrong the same way: `k != 1` against `NOT (k = 1)`, `-k` against `negative(k)`, `ceil(k)` against
`ceiling(k)`, `k % 2` against `mod(k, 2)`, `k + 1` against `1 + k`. With `grouping_id()` the values differ as well.

Unit HS1 refuses the class in the Hive spelling `GROUP BY a, b GROUPING SETS (...)`. The standard spelling is open.

The December 19 probe also reproduced the `nvl` and `coalesce` mismatch on
INSERT and CTAS. Other key pairs on writes, `ROLLUP` and `CUBE` with such
keys, DataFrame methods and other write paths remain outside that probe.

Up: [map.md](map.md).
