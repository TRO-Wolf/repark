# WINDOW-FRAME-FOLLOWING-1 — two window frames that answer rows outside the frame

**Rating: S2 for each shape (owner, 2026-12-15).** Wrong answers with no error, on today's route and in the bridged
plan.

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** the independent check of engine unit B1b-2b2 (#1606), on Spark 4.1.2 at default settings.

## Findings

1. **A ROWS frame wholly after the current row includes it at the edge.** `min(b) OVER (ORDER BY i ROWS BETWEEN 1
   FOLLOWING AND 3 FOLLOWING)` on the second-to-last row: Spark answers `NULL`; today's route and the bridged plan
   answer `9`, the current row's value.
2. **A RANGE frame over a double key.** `count(d) OVER (ORDER BY d RANGE BETWEEN 2.5 PRECEDING AND 0.5 PRECEDING)`:
   Spark answers `1`; today's route and the bridged plan answer `4`. Same family as
   [WINDOW-RANGE-NULL-ROW-1](window-range-null-row-1-card-2026-12-15.md).

Up: [map.md](map.md).
