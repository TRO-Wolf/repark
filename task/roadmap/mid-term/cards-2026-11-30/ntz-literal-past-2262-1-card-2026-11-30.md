# Card NTZ-LITERAL-PAST-2262-1: a `TIMESTAMP_NTZ` literal or CAST after 2262-04-11 is refused where Spark accepts it

**Date:** 2026-11-30. **Filed by:** the records clerk (`claude-haiku-5-5`), from STORE-TIMESTAMP-UTC-1's side findings.

**Status:** rated 2026-12-01, not dispatched. **Rating:** S2, not label-blocking, with year 9999 measured. The year-1 side is on UNIX-TIMESTAMP-TRUNCATE-1. The owner's words, item 5 of the 2026-12-01 ruling, verbatim:

> 5. Ratings: NTZ-LTZ-WRITE-REFUSAL-1 S2; NTZ-LITERAL-PAST-2262-1 S2, with
>    year 9999 measured; promoted text refused on the overwrite doors S2, as a
>    line on the widening card. None is label-blocking.

## Divergence

Main refuses a `TIMESTAMP_NTZ` literal or `CAST(... AS TIMESTAMP_NTZ)` after `2262-04-11 23:47:16.854775`. Spark 4.1.2 accepts `2999-12-31 23:30:00`.

## Measured

Measured 2026-12-01 by the orchestrator on main `9a01c613e` and Spark 4.1.2 with Iceberg 1.11.0: a New York session, built `TIMESTAMP_LTZ`, a local Hadoop catalog, ANSI on and off alike unless a row says otherwise. Each `INSERT` went into a fresh table `(id INT, ts TIMESTAMP_NTZ)`, and RePark's tables were read back on Spark.

| cell | Spark 4.1.2 | main |
|---|---|---|
| `TIMESTAMP_NTZ'2262-04-11 23:47:16.854775'` | `2262-04-11 23:47:16.854775`, `timestamp_ntz` | the same |
| `TIMESTAMP_NTZ'2262-04-11 23:47:16.854776'` | `2262-04-11 23:47:16.854776`, `timestamp_ntz` | refuses `INVALID_TYPED_LITERAL` |
| `TIMESTAMP_NTZ'2999-12-31 23:30:00'` | `2999-12-31 23:30:00` | refuses `INVALID_TYPED_LITERAL` |
| `TIMESTAMP_NTZ'9999-12-31 23:59:59.999999'` | `9999-12-31 23:59:59.999999` | refuses `INVALID_TYPED_LITERAL` |
| `CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ)`, ANSI on | `9999-12-31 23:59:59.999999` | refuses `CAST_INVALID_INPUT` |
| `CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ)`, ANSI off | `9999-12-31 23:59:59.999999` | fails with an Arrow `Invalid argument error` from `__repark_cast_timestamp_ntz__`, not a Spark error class |
| `CAST('2262-04-11 23:47:16.854776' AS TIMESTAMP_NTZ)` | the value | as the 9999 `CAST` rows, by ANSI mode |
| `INSERT INTO t VALUES (1, TIMESTAMP_NTZ'9999-12-31 23:59:59.999999')` | stores it | refuses `INVALID_TYPED_LITERAL`; Spark reads the table back empty |
| `INSERT INTO t VALUES (1, TIMESTAMP_NTZ'2999-12-31 23:30:00')` | stores it | refuses `INVALID_TYPED_LITERAL`; Spark reads the table back empty |

The first refused value is the first microsecond after `2262-04-11 23:47:16.854775`, the end of the 64-bit nanosecond range. Nothing is stored where Spark stores; no wrong value was seen.

## Where it was seen

STORE-TIMESTAMP-UTC-1's step 0, the probe in its design section 8.

## Not measured

The Spark answer for every shape in the grid; the DATE shapes (see DATE-NTZ-NANOSECOND-RANGE-1).
