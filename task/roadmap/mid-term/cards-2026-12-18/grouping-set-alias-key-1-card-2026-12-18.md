# GROUPING-SET-ALIAS-KEY-1 — a select alias used as a grouping-set key beside the column it names

**Rating: S0 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-18 by the reviewer of unit HS1 (`claude-opus-5-5`), as a read
under ANSI on and off, on Spark 4.1.2 with Iceberg 1.11.0, on the product of main `f00825b63` (v1.5.12).

**Status:** Open after #1630. [Local write reproduction](../../../../python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md) on both wheels.
The [local candidate](../../../../python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md#local-candidate)
refuses the measured failures. The owner approved temporary refusal on December 19.
Full Spark semantics, review and release verification remain open.

## Finding

`SELECT k AS a, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY GROUPING SETS ((k), (v), (a))` over
`u (k INT, v INT)` = (1,10), (1,20), (NULL,10), (2,20), (3,NULL).

Spark counts `a` as a third key: its `grouping_id` values are 3, 5 and 6. RePark resolves `a` to `k`, so the set
`(a)` repeats the set `(k)`: its `grouping_id` values are 1 and 2 and the rows differ.

Unit HS1 refuses a key that holds a select alias in the Hive spelling. The standard spelling is open.

The December 19 probe also reproduced the wrong rows on INSERT and CTAS.
An alias used alone, `spark.sql.groupByAliases=false` and other write paths
remain outside that probe.

Up: [map.md](map.md).
