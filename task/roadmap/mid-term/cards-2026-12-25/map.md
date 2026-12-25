# map — task/roadmap/mid-term/cards-2026-12-25/

Nine cards filed 2026-12-25 by the orchestrator, found by the independent reviews of #1718 and #1719, by the lane of the window repair (#1719), by the unit that repaired MERGE-SOURCE-NULL-ORDER-1 and by measuring units MV0 and RG0: three proposed S1, four proposed S2, one proposed S3, and one limitation by contract whose decision is the owner's. The ratings are proposed, none is the owner's yet.

## Cards

- [MERGE-SOURCE-READ-TWICE-1](merge-source-read-twice-1-card-2026-12-25.md) (proposed S1) — a MERGE reads its USING source once per pass, and when a later read returns other rows it stores a key already in the target or loses updates and deletes, with no error; open, the cure is designed and its build unit is running.
- [WINDOW-MOVING-FRAME-STATE-1](window-moving-frame-state-1-card-2026-12-25.md) (proposed S1) — a moving-frame window aggregate answers wrong values, with no error, after an extreme value, a NaN or an infinity passes, and INSERT and CTAS store them; open, repair decided, built after #1719 merges.
- [TEMP-VIEW-LIMIT-LOST-1](temp-view-limit-lost-1-card-2026-12-25.md) (proposed S1) — a temporary view whose query holds a LIMIT gives the statement that reads it that many rows from each partition of the table's files instead of in all, with no error, and a CTAS or MERGE from it stores or changes rows the view does not hold; open, a repair unit is briefed for a building seat.
- [MERGE-SOURCE-NULL-ORDER-1](merge-source-null-order-1-card-2026-12-25.md) (proposed S2) — a bare ORDER BY in the USING query of a MERGE places NULLs the DataFusion way, so the MERGE stores other rows than Spark with no error; open, its repair is pull request #1723, which is in review.
- [WINDOW-FRAME-NAN-SLIDING-1](window-frame-nan-sliding-1-card-2026-12-25.md) (proposed S2) — a NaN that has left a moving frame stays in its sum, average and deviation, with no error on both doors; part repaired by #1719, the rest taken over by WINDOW-MOVING-FRAME-STATE-1.
- [WINDOW-FRAME-OTHER-CAUSES-1](window-frame-other-causes-1-card-2026-12-25.md) (proposed S2) — six smaller causes make a window aggregate differ from Spark with no error, and the variance of a single NaN, not a window cause, is held here too; open, not dispatched.
- [WINDOW-RANGE-DAY-BOUND-ZONE-1](window-range-day-bound-zone-1-card-2026-12-25.md) (proposed S2) — a RANGE frame bound of a day counts 24 hours where Spark counts a calendar day, so in a session zone that changes its clock the rows of the day after a change are wrong; open, not dispatched.
- [ICEBERG-LIMIT-GATE-DELETED-ROWS-1](iceberg-limit-gate-deleted-rows-1-card-2026-12-25.md) (proposed S3) — a small LIMIT over an Iceberg table whose first file has 65,536 or more deleted rows opens every partition's first file, a cost, not a wrong answer; open, queued with the next Iceberg unit.
- [TA-RUNNING-SUM-TALIB-040-1](ta-running-sum-talib-040-1-card-2026-12-25.md) (no rating; a limitation by contract) — ta_stddev, ta_var and the Bollinger bands keep TA-Lib 0.4.0's error after an extreme value or a NaN; recorded, and the owner decides which library they must equal.

Up: [../map.md](../map.md).
