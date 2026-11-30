# Card LIT-NAIVE-DATETIME-1: `F.lit` of a naive `datetime` is read as UTC whatever the session zone

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29.

**Status:** filed 2026-11-29, not dispatched.

**Rating:** S1, label-blocking (the owner, 2026-11-29). The owner's words, verbatim (item 4b):

> F.lit of a naive datetime is read as UTC whatever the session zone. Its own unit; step 0 measures naive and aware values across session and process zones.

**Unit:** its own unit. Step 0 measures naive and aware values across the session and process zones.

## Divergence

`F.lit` of a naive `datetime(2024, 6, 15, 12, 0)` is read as 12:00 UTC on main whatever the session zone. Spark reads it in the Python process's zone, so the two agree only when that zone is UTC.

Measured 2026-11-29 on main `5f060597f` (its product tree equals `3f5cab6b2`'s), Spark 4.1.2. The probe set the Python process's zone with `TZ` and the session zone with `spark.sql.session.timeZone`, for four pairs (process, session). The cells are `unix_micros` of the selected value.

| cell | process Asia/Tokyo, session UTC | process UTC, session America/New_York | process and session Asia/Tokyo | process and session UTC |
|---|---|---|---|---|
| `F.lit(naive)`: Spark | 1718420400000000 | 1718452800000000 | 1718420400000000 | 1718452800000000 |
| `F.lit(naive)`: main | 1718452800000000 | 1718452800000000 | 1718452800000000 | 1718452800000000 |

## Also seen

A collected `TIMESTAMP` fed back as `filter(col("ts") == lit(v))` counts 0 rows on main where Spark counts 1 in both the New York and the Tokyo sessions; in the UTC sessions both count 1. The `createDataFrame` cells and the `toPandas()` line are on [COLLECT-SESSION-WALL-1](collect-session-wall-1-card-2026-11-29.md).

## Not measured

`F.lit` of an aware value, a write of an `F.lit` value, and the other doors.
