# Card LIT-NAIVE-DATETIME-1: `F.lit` of a naive `datetime` is read as UTC whatever the session zone

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29.

**Status:** filed 2026-11-29; step 0 2026-11-30; **built 2026-11-30** on branch `fix/lit-naive-datetime-1` by
`claude-opus-5-5`, under the owner's option (a). Unit folder: [task/wo/lit-naive-datetime-1/](../../../wo/lit-naive-datetime-1/).

**Rating:** S1, label-blocking (the owner, 2026-11-29). The owner's words, verbatim (item 4b):

> F.lit of a naive datetime is read as UTC whatever the session zone. Its own unit; step 0 measures naive and aware values across session and process zones.

The build ruling (the owner, 2026-11-30), verbatim:

> 3. LIT-NAIVE-DATETIME-1: option (a) with the far-year fix, inside the 60-line fence. The 53 cells are a named
>    exception on COLLECT-SESSION-WALL-1's card. The label input condition becomes: a Python datetime passed through
>    createDataFrame, collect or a literal equals Spark only when the session zone equals the Python process's zone.
>    The fix is pinned under a non-UTC process zone, and a mutant that restores the UTC reading must turn a pin red.
>    NTZ sessions stay as main, as a card line.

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
- Every form that turns a Python value into a column reaches it: `Column._to_column` (the operators, `eqNullSafe`),
  `isin`, `between`, `when` / `otherwise`, and explicit `F.lit` (`coalesce`, `array`, writes).
- Kept as main: a naive value in a `TIMESTAMP_NTZ` session; any value before 1900 (below); the display, column name
  and SQL text of the literal; `createDataFrame`, `collect()` and `TimestampType.toInternal` / `fromInternal`.
- 51 added product lines (Python 36, Rust 15; the Rust unit test is 18 more), `functions.py` 1908 to 1896 lines.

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

No literal alone, comparison with a column, `isin`, `between`, `when`, `coalesce` or write moved off.

## NTZ sessions stay as main

Under `spark.sql.timestampType = TIMESTAMP_NTZ`, Spark's naive literal is `timestamp_ntz`. Following it moved 252 NTZ
cells off (and 212 on) on the step 0 grid, through RePark's NTZ/LTZ coercion: `coalesce` and `when` keep
`timestamp_ntz` where Spark widens to `timestamp`, the NTZ-to-LTZ cast reads UTC, and year 9999 refuses with
`CAST_INVALID_INPUT`. A naive literal in an NTZ session keeps main's reading.

## Before 1900

Card line (owner, 2026-11-30).

Spark rebases a `java.sql.Timestamp` from before the zone's first standard-time transition through the JVM zone's
calendar. At 1600 its literal sits 1,139 s (Asia/Tokyo process) or 238 s (America/New_York process) from the exact
instant, naive or aware; in a UTC process it is exact. Reading those years exactly moved comparison cells off that
main and Spark both answered `False`, so values before 1900 keep main's path. The far-year fix therefore covers the
years after 2262; an aware value before 1677 keeps main's session-zone reading.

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
- Mutant M1, a naive value read with `calendar.timegm` (main's UTC reading): 16 of the 24 pin cases red
  ([mutants.json](../../../wo/lit-naive-datetime-1/evidence/mutants.json)).
- Far-year probe (process UTC and Asia/Tokyo, sessions UTC, Asia/Tokyo, America/New_York, LTZ and NTZ, values 1600,
  2024, 2300, 9999 naive and aware): 200 cells moved on, 0 off; writes of the literal read back on Spark 24 on, 0 off.
- Spark-door scoreboard: EQUAL 9,223 of 16,645 on main and head, 0 moved (its harness runs `TZ=UTC`).
- Counts: [evidence/counts.json](../../../wo/lit-naive-datetime-1/evidence/counts.json); the 53 cells:
  [evidence/moved-off-53.tsv](../../../wo/lit-naive-datetime-1/evidence/moved-off-53.tsv).

## Not measured

`MERGE` keys built with a naive literal (the condition travels as SQL text, whose `TIMESTAMP '<wall>'` is read in the
session zone, as on main), `overwrite(condition)` (main refuses a timestamp predicate on every pair), and process
zones other than UTC, Asia/Tokyo and America/New_York.
