# Card COLLECT-SESSION-WALL-1: `collect()` of a `TIMESTAMP` gives the session-zone wall, where PySpark gives the Python process's local wall

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), under the owner's twin rule of 2026-11-29, clause (d), verbatim: "The twin's wrong answer is on a card before merge, S1 if it is a silent wrong write."

**Status:** rated and filed 2026-11-29, not dispatched.

**Rating:** S2, kept by design, not label-blocking (the owner, 2026-11-29). The owner's words, verbatim:

> COLLECT-SESSION-WALL-1 is S2, kept by design, not label-blocking. Correct the card: it is not display only. createDataFrame of a naive datetime stores a different instant from Spark when the session zone differs from the process zone. That becomes a label input condition.

## Divergence

PySpark 4.1.2 turns a collected `TIMESTAMP` into a Python `datetime` in the Python process's local zone. RePark's `TimestampType.fromInternal` uses the session zone instead, by design. The parity registry ([docs/spark-sql-iceberg-parity.md](../../../../docs/spark-sql-iceberg-parity.md)) records the design in TZ-7 ("`TimestampType.toInternal`/`fromInternal` use the session zone (Q12), not the host") and in TY-TIMESTAMP-LTZ ("`collect()` in a non-UTC session answers the session-zone wall (TZ-7 Q12)").

The collected wall therefore differs whenever the session zone and the Python process's local zone differ.

## Not display only: `createDataFrame` stores another instant

SQL reads still equal Spark: in the 2026-11-29 probe on main `5f060597f`, the `unix_micros` and `CAST(... AS STRING)` of a SQL timestamp literal agree in all four pairs of that probe. The earlier "display only" measurement also found the CTAS, `INSERT` and `INSERT OVERWRITE` cells of the measured values reading back equal to Spark's table; the 2026-11-29 probe ran no SQL write of a timestamp value.

`createDataFrame` of a naive `datetime` does not equal Spark. The 2026-11-29 probe set the Python process's zone with `TZ` and the session zone with `spark.sql.session.timeZone`, wrote `datetime(2024, 6, 15, 12, 0)` with `writeTo().append()` to an Iceberg table, and the stored value was read on Spark as `unix_micros`. Main's side is RePark's writer, Spark's side is PySpark's:

- process Asia/Tokyo, session UTC: main stores `1718452800000000`, Spark `1718420400000000`;
- process UTC, session America/New_York: main stores `1718467200000000`, Spark `1718452800000000`;
- process and session Asia/Tokyo, and process and session UTC: main and Spark agree.

An aware `datetime` (UTC) is stored equal in every pair, at `1718452800000000`.

Widened by the owner on 2026-11-30. **Label input condition:** a Python `datetime` passed through `createDataFrame`, `collect` or a literal equals Spark only when the session zone equals the Python process's zone.

## Named exception for LIT-NAIVE-DATETIME-1 (owner, 2026-11-30; restated 2026-12-01)

The owner's words, verbatim (2026-11-30, item 3): "The 53 cells are a named exception on COLLECT-SESSION-WALL-1's card."

Widened by the owner on 2026-11-30 evening: the exception is the family, not the 53-cell list. The owner's words, verbatim (2026-11-30 evening, item 4, first sentence): "the exception is the family: a value that crossed createDataFrame or collect meets a literal, with the session zone unlike the process zone."

Restated by the owner on 2026-12-01, after the verifier's F-2. The owner's words, verbatim (2026-12-01, item 1):

> 1. #1456: delta 1 is approved: cut on the instant (before 1900-01-01T00:00Z
>    keeps main's path), a Kolkata pin, the card wording. Fresh builder, then a
>    narrow re-check by a fresh verifier. F-2 is inside the exception. The
>    family is: session zone unlike the process zone, the cell crosses
>    createDataFrame or collect, and the literal's unix_micros equals Spark's.
>    The cards and the PR body name the collected literal and the OverflowError
>    cell. Merge #1456 on PASS, green CI and no cell off Spark outside the
>    family.

The family is three conditions that all hold:

1. the session zone is unlike the process zone;
2. the cell crosses `createDataFrame` or `collect`;
3. the literal's `unix_micros` equals Spark's.

An off cell outside that family fails the verifier.

- LIT-NAIVE-DATETIME-1 reads a naive `F.lit` in the Python process's zone, as PySpark does.
- `createDataFrame` and `collect()` keep the session zone by this card's design.
- So `filter(col == lit(v))`, with `v` taken from `collect()` or from `createDataFrame`, matched on main only because both sides were read in the same wrong zone. It moves off Spark in 53 cells, measured in step 0's grid, every one in a pair whose session zone differs from the process zone:

| process zone, session zone | form | cells |
|---|---|---|
| Asia/Tokyo, UTC | `filter(p == lit(collected p))` | 9 |
| Asia/Tokyo, UTC | `createDataFrame([(v,)]).filter(ts == lit(v))`, explicit and inferred schema | 6 and 6 |
| America/New_York, UTC | the same three forms | 9, 6 and 6 |
| UTC with Asia/Tokyo; UTC with America/New_York; Asia/Tokyo with America/New_York | the same forms, value 9999-12-31 | 3 each |
| America/New_York, Asia/Tokyo | the `createDataFrame` forms, value 9999-12-31 | 2 |

Measured in the build's pin grid, the same family outside that list (10 cells, from LIT-NAIVE-DATETIME-1's card): `filter(p == lit(collected p))` with the far-year seeds (6 cells, process Asia/Tokyo and America/New_York, session UTC), and `timestamp_diff("HOUR", lit(datetime(2024, 1, 1)), ts)` after `createDataFrame(rows, ddl)` (4 cells, process Asia/Tokyo and America/New_York, session UTC, both ANSI modes).

The collected literal is inside the family (F-2, ruled 2026-12-01): `select(F.lit(v)).collect()` and
`withColumn("x", F.lit(v)).collect()` move off in 276 cells of LIT-NAIVE-DATETIME-1's delta 1 attack grid (138 each),
every one with the session zone unlike the process zone and the literal's `unix_micros` equal to Spark's; only this
card's session-zone render differs. Naive `2024-06-15 12:00` under an Asia/Tokyo process with a UTC session collects
as `12:00` on Spark and main and as `03:00` on RePark.

The OverflowError cell: naive `datetime(9999, 12, 31, 23, 59, 59, 999999)` collected through `select(F.lit(v))` or
`withColumn` under an America/New_York process with a UTC, Asia/Tokyo, Asia/Kolkata or Europe/Moscow session. Spark
and main return `datetime.datetime(9999, 12, 31, 23, 59, 59, 999999)`; RePark raises `OverflowError: date value out
of range`, because the session-zone render of the exact instant passes year 9999. 36 of the 276 cells raise it (the
list is on [LIT-NAIVE-DATETIME-1's card](lit-naive-datetime-1-card-2026-11-29.md)).

Outside the family no cell moved off: every literal that does not cross `collect`, every comparison, `isin`,
`between`, `when`, `coalesce`, filter and write equals main or Spark in the re-measured corpora.

NTZ sessions stay as main.

## Where it was seen (2026-11-29)

The narrow re-check of DATETIME-PATTERN-PARSE-1 (#1448), after it merged main `3f5cab6b2`, ran 14 `SELECT` cells in UTC sessions: `to_timestamp('2024-06-15 12:34:56.5', 'yyyy-MM-dd HH:mm:ss.SSSSSS')` alone, under `GROUP BY 1`, `GROUP BY` the value, `HAVING`, `ROLLUP` and `GROUPING SETS`. The PR's answer equals main's answer for the twin text `'2024-06-15 12:34:56.500000'`, so under the twin rule these cells are card lines on #1448, carried by this card. [GROUPBY-CONST-EMPTY-1's card](../groupby-const-empty-1-card-2026-11-29.md) (#1451, merged 2026-11-29) also lists this divergence as out of scope.

## Also seen

`toPandas()` answers a UTC-aware pandas `Timestamp` where PySpark answers a naive session-zone wall, in all four pairs of the same probe (the parity registry already records the `datetime64[us, UTC]` dtype).

A collected `TIMESTAMP` fed back as `filter(col("ts") == lit(v))` counts 0 rows on main where Spark counts 1 in both the New York and the Tokyo sessions; that line is on [LIT-NAIVE-DATETIME-1](lit-naive-datetime-1-card-2026-11-29.md).

## Not measured

Other doors (`toArrow`, `toLocalIterator`) and `TIMESTAMP_NTZ` columns.
