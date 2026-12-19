# GROUPING-ID-CUBE-ROLLUP-ORDER-1 — `GROUP BY CUBE (k), ROLLUP (v)` numbers `grouping_id` unlike Spark

**Rating: S0 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-18 by the reviewer of unit HS1 (`claude-opus-5-5`), as a read
under ANSI on and off, on Spark 4.1.2 with Iceberg 1.11.0, on the product of main `f00825b63` (v1.5.12) and on
unit HS1's head.

**Status:** Contained on main by [#1630](https://github.com/TRO-Wolf/repark/pull/1630) on 2026-12-19. See [release state](../../../../STATUS.md#release-state) for availability.

## Finding before #1630

`SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY CUBE (k), ROLLUP (v)` over
`u (k INT, v INT)` = (1,10), (1,20), (NULL,10), (2,20), (3,NULL).

The key columns and the counts equal Spark's. The `grouping_id` column does not: where Spark gives 1, RePark gives
2, and where Spark gives 2, RePark gives 1. A statement that filters or stores `grouping_id` gets other rows.

Outside the original measurement were the other pairs of grouping constructs in one GROUP BY (`ROLLUP (k), CUBE (v)`, a plain key beside a
construct, `GROUPING SETS (...)` beside `ROLLUP (...)`), `grouping(col)`, and every write.

Up: [map.md](map.md).
