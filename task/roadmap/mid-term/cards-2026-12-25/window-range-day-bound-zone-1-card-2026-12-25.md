# WINDOW-RANGE-DAY-BOUND-ZONE-1 — a RANGE frame bound of a day counts 24 hours where Spark counts a calendar day

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** A wrong window value with no error, in a
session zone that changes its clock, for the rows of the day after a change. A session that sets no zone runs in
the machine's zone, so the default path reaches it. The published 1.5.13 has it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the lane of the window
repair (#1719). **Measured:** 2026-12-25 by the orchestrator on the 1.5.13 from PyPI, on the third candidate
(`416f7a286`) and on the wheel of #1719, against Spark 4.1.2 live. Raw outputs are outside the tree, in the
orchestrator's plan folder (`results/range-frame-day-dst`).

**Status:** open, not dispatched.

## Finding

`sum(x) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW)` over a
TIMESTAMP key. Spark moves the bound by the days of the interval in the calendar of the session zone, then by
what is left of it: across a clock change one day is 23 or 25 hours. RePark moves it by 24 hours.

Over 192 hourly rows around the two clock changes of 2026 in New York, with eight frames and three session
zones (24 cells):

- **In `America/New_York` 6 of the 8 frames differ from Spark, on 44 to 48 of the 192 rows each**: the rows of
  the day after each change. Where Spark's frame holds 24 rows, RePark's holds 25. The six: `INTERVAL 1 DAYS`,
  `INTERVAL '1' DAY`, `INTERVAL '24' HOUR` and `INTERVAL '36' HOUR` PRECEDING, `INTERVAL '1' DAY` FOLLOWING, and
  the frame from two days to one day before the row. A bound of 24 or 36 hours differs as well, because Spark
  counts every full 24 hours of a bound as a calendar day.
- Equal in every zone: a bound of 23 hours, and the frame of one day over a TIMESTAMP_NTZ key.
- Equal in `UTC` and in `Europe/London`, whose clock does not change inside the data.

The wheel of #1719 gives the same 24 verdicts as the candidate: that repair neither causes this nor cures it.

The plain shift is right on `staging`: `ts - INTERVAL '1' DAY`, `ts + INTERVAL '1' DAY`,
`ts - INTERVAL '24' HOUR` and `ts + INTERVAL '36' HOUR` equal Spark in all three zones (15 cells with a 23-hour
control). The 1.5.13 from PyPI differs on those four in New York, and on the same six frames.

Not measured: a write. The cells are queries; an INSERT of such a query would store what the query answers.

## Repair

The frame's bound has to use the calendar rule that the plain shift already uses, for a zoned key and a bound of
a day or more. Sub-day bounds and TIMESTAMP_NTZ keys need nothing.

Up: [map.md](map.md).
