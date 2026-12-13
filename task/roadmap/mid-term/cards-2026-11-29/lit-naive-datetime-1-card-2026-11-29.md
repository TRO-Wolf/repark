# Card LIT-NAIVE-DATETIME-1: `F.lit` of a naive `datetime` is read as UTC whatever the session zone

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29.

**Status:** filed 2026-11-29; step 0 2026-11-30; **built 2026-11-30** on branch `fix/lit-naive-datetime-1` by
`claude-opus-5-5`, under the owner's option (a); **delta 1 2026-12-01** (the cut on the instant, the Kolkata pin,
the card wording). Unit folder: [task/wo/lit-naive-datetime-1/](../../../wo/lit-naive-datetime-1/).

**Rating:** S1, label-blocking (the owner, 2026-11-29). The owner's words, verbatim (item 4b):

> F.lit of a naive datetime is read as UTC whatever the session zone. Its own unit; step 0 measures naive and aware values across session and process zones.

The build ruling (the owner, 2026-11-30), verbatim:

> 3. LIT-NAIVE-DATETIME-1: option (a) with the far-year fix, inside the 60-line fence. The 53 cells are a named
>    exception on COLLECT-SESSION-WALL-1's card. The label input condition becomes: a Python datetime passed through
>    createDataFrame, collect or a literal equals Spark only when the session zone equals the Python process's zone.
>    The fix is pinned under a non-UTC process zone, and a mutant that restores the UTC reading must turn a pin red.
>    NTZ sessions stay as main, as a card line.

The delta 1 ruling (the owner, 2026-12-01), verbatim:

> 1. #1456: delta 1 is approved: cut on the instant (before 1900-01-01T00:00Z
>    keeps main's path), a Kolkata pin, the card wording. Fresh builder, then a
>    narrow re-check by a fresh verifier. F-2 is inside the exception. The
>    family is: session zone unlike the process zone, the cell crosses
>    createDataFrame or collect, and the literal's unix_micros equals Spark's.
>    The cards and the PR body name the collected literal and the OverflowError
>    cell. Merge #1456 on PASS, green CI and no cell off Spark outside the
>    family.

## Divergence

`F.lit` of a naive `datetime(2024, 6, 15, 12, 0)` is read as 12:00 UTC on main whatever the session zone. Spark reads it in the Python process's zone, so the two agree only when that zone is UTC.

Measured 2026-11-29 on main `5f060597f` (its product tree equals `3f5cab6b2`'s), Spark 4.1.2. The probe set the Python process's zone with `TZ` and the session zone with `spark.sql.session.timeZone`, for four pairs (process, session). The cells are `unix_micros` of the selected value.

| cell | process Asia/Tokyo, session UTC | process UTC, session America/New_York | process and session Asia/Tokyo | process and session UTC |
|---|---|---|---|---|
| `F.lit(naive)`: Spark | 1718420400000000 | 1718452800000000 | 1718420400000000 | 1718452800000000 |
| `F.lit(naive)`: main | 1718452800000000 | 1718452800000000 | 1718452800000000 | 1718452800000000 |

## The measured rule (Spark 4.1.2)

PySpark's `DatetimeConverter` serves `F.lit`, the `Column` operators, `isin`, `between` and `when` / `otherwise`:
a naive value is `time.mktime(v.timetuple())`, the Python process's zone; an aware value is
`calendar.timegm(v.utctimetuple())`, its own offset. The session zone does not change the instant. Under
`spark.sql.timestampType = TIMESTAMP_NTZ` a naive value becomes a `timestamp_ntz` wall instead.

Main took a naive value as a UTC wall and parsed the text at nanoseconds; a year outside 1677 to 2262 fell back to
`to_timestamp(text)`, a session-zone wall, for aware values too: `datetime(2300, 1, 1, tzinfo=UTC)` in an
Asia/Tokyo session gave `10413759600000000` where Spark gives `10413792000000000`.

## The fix

- `python/repark/src/repark/spark/functions_lit.py::_lit_datetime` (moved out of `functions.py::lit`): a naive value
  reads `time.mktime`, an aware one `calendar.timegm`, and the instant goes to the new
  `crates/repark-python/src/column/display/construct.rs::lit_timestamp_micros` as a microsecond literal, with no
  parse, so the years after 2262 keep their instant (the far-year fix).
- The cut is on the instant (delta 1): the literal's microseconds are computed first, and main's
  `lit_timestamp(text)` path is kept when that instant precedes `1900-01-01T00:00:00Z`
  (`-2_208_988_800_000_000` µs) or the value is naive in a `TIMESTAMP_NTZ` session. No year test remains.
- Every form that turns a Python value into a column reaches it: `Column._to_column` (the operators, `eqNullSafe`),
  `isin`, `between`, `when` / `otherwise`, and explicit `F.lit` (`coalesce`, `array`, writes).
- Kept as main: a naive value in a `TIMESTAMP_NTZ` session; any value whose instant precedes
  `1900-01-01T00:00:00Z` (below); the display, column name and SQL text of the literal; `createDataFrame`,
  `collect()` and `TimestampType.toInternal` / `fromInternal`.
- 52 added product lines (Python 37, Rust 15; the Rust unit test is 18 more), `functions.py` 1908 to 1896 lines.

The far-year fix after 2262 only is accepted (owner, 2026-11-30).

## Moved cells (step 0 grid, re-run on the built package)

Grid: process `TZ` UTC, Asia/Tokyo, America/New_York x the same three session zones x built LTZ and NTZ x ANSI on and
off; 9 values; 25 forms plus `writeTo().append()` and `insertInto` read back on Spark. 6,012 comparable cells.

| | EQUAL main | EQUAL head | moved on | moved off | changed, still unlike |
|---|---|---|---|---|---|
| whole grid | 3,410 | 4,305 | 948 | 53 | 0 |
| writes (`append`, `insertInto`, read on Spark) | 156 | 228 | 72 | 0 | 0 |

Moved on: `lit`, `when`, `when(...).otherwise`, `coalesce`, `array`, `==`, `!=`, `isin`, `between` (72 each),
`<`, `>=`, `filter ==`, `filter isin` (36 each), a SQL `TIMESTAMP` wall compared with the literal (50), writes (72).
The controls (`createDataFrame` explicit and inferred, `collect`, `fillna`, `na.fill`) and every NTZ-session cell
answer as main.

## The named exception: the cross-door family

The owner's words, verbatim (2026-11-30 evening, item 4, first two sentences): "the exception is the family: a value that crossed createDataFrame or collect meets a literal, with the session zone unlike the process zone. An off cell outside that family fails the verifier."

The family, as the owner states it on 2026-12-01, is three conditions that all hold:

1. the session zone is unlike the process zone;
2. the cell crosses `createDataFrame` or `collect`;
3. the literal's `unix_micros` equals Spark's.

Every off cell below meets all three. Condition 3 is measured, not argued: for a cell that feeds a collected value
back into `F.lit`, the literal of that collected value was evaluated on Spark and on RePark in the same process and
session zones. The by-condition counts are in [evidence/counts.json](../../../wo/lit-naive-datetime-1/evidence/counts.json)
(`delta_1.off_by_condition`).

The 53 cells that move off are the owner's named exception, filed on
[COLLECT-SESSION-WALL-1](collect-session-wall-1-card-2026-11-29.md). Each one mixes the session-zone door with the
literal: `filter(col == lit(v))` with `v` a value `collect()` returned (21 cells), and
`createDataFrame([(v,)]).filter(col("ts") == lit(v))` with an explicit or inferred schema (32 cells). Main read both
sides in the session zone's terms when the session was UTC, so the pair agreed by compensation. The list is
`evidence/moved-off-53.tsv`.

### Family members measured outside step 0's grid

The build measured more cells of the same cross-door family, each a value from the session-zone door meeting the
literal when the session zone is UTC and the process zone is not. The owner's family exception covers them:

| process, session | cell | Spark | main | head |
|---|---|---|---|---|
| Asia/Tokyo, UTC; America/New_York, UTC | `filter(p == lit(collected p))`, seeds `2300-01-01 UTC`, `2300-01-01 00:00:00.25-05:00`, `9999-12-31 12:00 UTC` (pin grid; 6 cells) | 1 | 1 | 0 |
| America/New_York, UTC | `createDataFrame(rows, ddl)` then `timestamp_diff("HOUR", lit(datetime(2024, 1, 1)), ts)`, both ANSI modes (the frame of `test_fnp11a_temporal.py`; 2 cells) | 1657 | 1657 | 1652 |
| Asia/Tokyo, UTC | the same, both ANSI modes (2 cells) | 1657 | 1657 | 1666 |

### The collected literal (inside the family, owner 2026-12-01)

`s.range(1).select(F.lit(v)).collect()` and `s.range(1).withColumn("x", F.lit(v)).collect()` move off Spark in 276
cells of the delta 1 attack grid (138 each; 5 process zones x 5 session zones, LTZ and NTZ, 34 values). The verifier
counted 276 on the build; on the delta 1 head 274 of those stay off, 2 return to main's answer (naive
`1900-01-01 00:00` under Asia/Tokyo with a UTC session, now before the cut), and 2 are new (naive
`1899-12-31 23:59:59` under America/New_York with a UTC session, now after it). In every one the session zone is
unlike the process zone and the literal's `unix_micros` equals Spark's; only `collect`'s session-zone render
(COLLECT-SESSION-WALL-1) differs, where main matched by compensation. For example, naive `2024-06-15 12:00` under an
Asia/Tokyo process with a UTC session collects as `12:00` on Spark and main and as `03:00` on RePark.

### The OverflowError cell

`datetime(9999, 12, 31, 23, 59, 59, 999999)`, naive, collected through `select(F.lit(v))` or `withColumn` under an
America/New_York process with a UTC, Asia/Tokyo, Asia/Kolkata or Europe/Moscow session: Spark (and main) return
`datetime.datetime(9999, 12, 31, 23, 59, 59, 999999)`; RePark raises `OverflowError: date value out of range`,
because `collect` renders the exact instant, `10000-01-01T04:59:59.999999Z`, in the session zone, past year 9999.
36 of the 276 cells raise it, every one inside the family: the naive value under a process zone west of the
session zone (10 process and session pairs), `9999-12-31 23:59:59.999999+00:00` under a UTC process with an
Asia/Tokyo, Asia/Kolkata or Europe/Moscow session, and `9999-12-31 12:00-05:00` under a UTC process with an
Asia/Tokyo session (the aware ones in LTZ and NTZ sessions).

Outside the family, an aware `9999-12-31 23:59:59.999999+00:00` collected under an Asia/Kolkata, Europe/Moscow or
Asia/Tokyo process, with the session zone equal to the process zone, answers three ways. Spark raises `ValueError:
year 10000 is out of range`, main returns `datetime(9999, 12, 31, 23, 59, 59, 999999)`, and RePark raises
`OverflowError: date value out of range`. Main was already unlike Spark, so it is not an off cell. Measured
2026-12-01 by the re-check, through `select(F.lit(v))`, `withColumn`, and the `array`, `coalesce`, `when`, join,
`union`, `groupBy`, `max` and `struct` forms.

Outside the family no cell moved off: in the re-measured corpora no cell that crosses neither `createDataFrame` nor
`collect` (a literal, a comparison with a session-written column, `isin`, `between`, `when`, `coalesce`, a filter or
a write) answers unlike Spark where main answered like it. Four such cells change while staying unlike Spark, as on
main: `lit(v) - INTERVAL 1 DAY` on the New York gap and overlap, where RePark subtracts 24 hours and Spark a
calendar day in the session zone.

## NTZ sessions stay as main

Under `spark.sql.timestampType = TIMESTAMP_NTZ`, Spark's naive literal is `timestamp_ntz`. Following it moved 252 NTZ
cells off (and 212 on) on the step 0 grid, through RePark's NTZ/LTZ coercion: `coalesce` and `when` keep
`timestamp_ntz` where Spark widens to `timestamp`, the NTZ-to-LTZ cast reads UTC, and year 9999 refuses with
`CAST_INVALID_INPUT`. A naive literal in an NTZ session keeps main's reading.

## Before the instant 1900-01-01T00:00:00Z

Card line (owner, 2026-11-30); the cut is on the instant (owner, 2026-12-01).

Spark rebases a literal whose instant precedes `1900-01-01T00:00:00Z` through the JVM zone's calendar and reads every
later instant exactly. Measured on Spark 4.1.2 for delta 1, naive walls 1 µs before that instant, at it and 1 s after
it, each in a UTC session and in a session in the process zone (the two answer alike):

| process zone | wall at the instant | Spark's literal less the exact instant: 1 µs before / at / 1 s after | main's literal less the exact instant |
|---|---|---|---|
| Asia/Kolkata | 1900-01-01 05:21:10 | +530 s / 0 / 0 | +19,270 s |
| Europe/Moscow | 1900-01-01 02:30:17 | +1,783 s / 0 / 0 | +9,017 s |
| Europe/Paris | 1900-01-01 00:09:21 | +3,039 s / 0 / 0 | +561 s |
| Asia/Shanghai | 1900-01-01 08:05:43 | -343 s / 0 / 0 | +29,143 s |
| Asia/Dubai | 1900-01-01 03:41:12 | +1,128 s / 0 / 0 | +13,272 s |

So a literal whose instant precedes `1900-01-01T00:00:00Z` keeps main's path, and from that instant on it reads the
exact instant, as Spark does. Over the 250 boundary cells (the literal, `==`, `isin`, `between` and a filter count
against a column holding the exact instant) the delta 1 head equals Spark in 220 and main in 120, 100 moved on and
0 off; the 30 unlike both are the literal's own value 1 µs before the instant and earlier, as on main.

Card lines (F-4): these values are unlike Spark on main and on the head alike, because their instant precedes
`1900-01-01T00:00:00Z`:

- `1600-01-01` in every process zone, naive or aware: Spark's literal sits 1,139 s (Asia/Tokyo process) or 238 s
  (America/New_York process) from the exact instant;
- a naive wall from `1900-01-01 00:00` up to the zone's offset in 1900: 5 h 21 min in Asia/Kolkata, 2 h 30 min in
  Europe/Moscow, 9 min in Europe/Paris, 8 h 5 min in Asia/Shanghai, 3 h 41 min in Asia/Dubai and 9 h in Asia/Tokyo.
  Asia/Tokyo kept its standard offset in 1900, so Spark's literal there is exact and the build had moved those cells
  on; under the cut they answer as main again;
- aware values whose instant precedes `1900-01-01T00:00:00Z`, such as `1900-01-01 00:30+14:00`, under Asia/Kolkata
  and Europe/Moscow processes.
- a naive value before `1900-01-01T00:00:00Z` in a zone already on standard time by then (America/New_York from
  1883, Asia/Tokyo from 1888, Europe/Berlin from 1893): Spark reads it exactly, and main and the head read the UTC
  wall. Spark's literal less the exact instant is 0 s for New York 1890-06-01, 1899-06-01 and 1899-12-31, Tokyo 1890
  and 1899, and Berlin 1899; the head's is −18,000 s, +32,400 s and +3,600 s. At the boundary, the New York and
  Tokyo walls 1 µs before the instant give Spark `True`, `1` and a stored row, and main and the head `False`, `0`
  and no row (measured 2026-12-01 by the re-check).

An aware value before 1677 keeps main's session-zone reading.

## DST overlap

Card line (owner, 2026-11-30).

A naive value inside a daylight-saving overlap (`2024-11-03 01:30` in New York) is ambiguous to `time.mktime`; glibc
picks the offset from its own call history. Spark answered EST (`1730615400000000`) in step 0 and EDT
(`1730611800000000`) in the pin recording, so the pins hold no overlap value.

## Label input condition

A Python `datetime` passed through `createDataFrame`, `collect` or a literal equals Spark only when the session zone
equals the Python process's zone.

## Pins, mutant, replays

- [test_lit_naive_datetime_1.py](../../../../python/repark/tests/timestamps/test_lit_naive_datetime_1.py): 424 Spark
  4.1.2 cells recorded under Asia/Tokyo and America/New_York process zones, each with a UTC session and a session in
  the process zone; 7 values (naive whole, microsecond, 1960; aware +09:00; aware 2300 UTC, 2300 -05:00 with
  microseconds, 9999 UTC). Head equals Spark on 390, main on 198; 206 moved on, 14 off, all `filter(p == lit(collected
  p))` in a UTC session (8 of them cells of the 53, 6 the far-year seeds above). The test sets `TZ` and calls
  `time.tzset()` itself and restores both.
- The Kolkata pin (delta 1): under an Asia/Kolkata process, naive `datetime(1900, 1, 1)` beside a `timestamp_micros`
  column of its exact instant, through `==`, `isin`, `between`, a `filter` count and a `filter` then
  `writeTo().append()` read back, in a UTC session and in a Kolkata session: 10 Spark 4.1.2 cells, all `False`, `0`
  or no row. All 10 are red on the build (`True`, `1`, one stored row) and green on delta 1
  (`test_a_naive_wall_before_the_1900_instant_compares_like_spark` and the `eq`, `isin`, `between`, `filter_eq` and
  `filter_append` forms). The 424 recorded cells re-record unchanged.
- Mutant M1, a naive value read with `calendar.timegm` (main's UTC reading): 16 of the 26 pin cases red, the same 16
  as on the build. Mutant M2, the year cut restored (`value.year < 1900`): 6 of the 26 red, the Kolkata pin among them
  ([mutants.json](../../../wo/lit-naive-datetime-1/evidence/mutants.json)).
- Delta 1 attack grid (the verifier's, 115,600 cells: 5 process zones x 5 session zones, LTZ and NTZ, ANSI on and off,
  34 values, 39 forms): 59,846 equal, 23,375 moved on, 276 off (the collected literal, all in the family), 32,103
  unlike both. Its writes grid (2,375 stored cells, read back on Spark): 827 equal, 1,225 on, 0 off, 323 unlike both
  and none of them changed from main.
- Far-year probe (process UTC and Asia/Tokyo, sessions UTC, Asia/Tokyo, America/New_York, LTZ and NTZ, values 1600,
  2024, 2300, 9999 naive and aware): 200 cells moved on, 0 off; writes of the literal read back on Spark 24 on, 0 off.
- Spark-door scoreboard: EQUAL 9,223 of 16,645 on main and head, 0 moved (its harness runs `TZ=UTC`). On delta 1,
  against main `9a01c613e`: EQUAL 9,238 of 16,645 on both, 0 moved.
- Delta 1 replays step 0's grid (6,048 answers), the pin grid (424) and the far-year probe (594) cell for cell as the
  build recorded them; none of their values falls between the year cut and the instant cut.
- Counts: [evidence/counts.json](../../../wo/lit-naive-datetime-1/evidence/counts.json); the 53 cells:
  [evidence/moved-off-53.tsv](../../../wo/lit-naive-datetime-1/evidence/moved-off-53.tsv).

## Not measured

`MERGE` keys built with a naive literal (the condition travels as SQL text, whose `TIMESTAMP '<wall>'` is read in the
session zone, as on main), `overwrite(condition)` (main refuses a timestamp predicate on every pair), and process
zones other than UTC, America/New_York, Asia/Tokyo, Asia/Kolkata and Europe/Moscow (the boundary probe adds
Europe/Paris, Asia/Shanghai and Asia/Dubai).
