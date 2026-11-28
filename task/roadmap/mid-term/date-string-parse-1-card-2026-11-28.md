# DATE-STRING-PARSE-1 — a string becomes a `DATE` by Spark's rule

**Severity:** S1 (main stores a wrong `DATE` and filters wrong rows). Owner word 2026-11-28: it merges before unit 2's
NTZ batch. Size: the owner accepted 288 product lines (2026-11-28); the empty-source overwrite fix brought
it to 379 added, 7 deleted, and the extra lines are with the owner. Parent: TIMESTAMP-NTZ-STRING-PARSE-1 (unit 2), which lists DATE strings as this candidate; scout family
F01. Evidence: [../../wo/date-string-parse-1/](../../wo/date-string-parse-1/).

## The divergence

Main turned a string into a `DATE` with Arrow's cast: it read the whole text as a timestamp, moved an offset to UTC
and took the UTC date, and refused or NULLed text Spark reads. Spark reads the leading date fields only. In UTC, both
ANSI modes:

| Text | Spark 4.1.2 | Main |
|---|---|---|
| `year('2024-01-01T03:04:05.123456+05:30')` | 2024 | 2023 |
| `CAST('2024-01-01T23:30:00-08:00' AS DATE)` | `2024-01-01` | `2024-01-02` |
| `CAST('2024-06-15 12:34' AS DATE)`, `'  2024-06-15  '`, `'2024-6-5 2:3:4'`, `'2024-02'`, `'10000-01-01'` | the date | refuses |
| `CAST(s AS DATE)` over `'bad'`, `'2024-02-30'`, `''` | NULL; `CAST_INVALID_INPUT` with ANSI | refuses with Arrow's text |
| `CAST(s AS DATE)` over `'2024-06-15t12:00:00'`, `'20240615'` | NULL; `CAST_INVALID_INPUT` with ANSI | `2024-06-15` |
| `WHERE d = '2024-01-01T03:04:05+05:30'` over `DATE '2024-01-01'` | 1 row | 0 rows |

## The fix

- `crates/repark-functions/src/spark_string_date.rs::SparkStringDateCast`, an analyzer rule right after
  `type_coercion` in `registration::analyzer_rules`, turns every `CAST`/`TRY_CAST` from a string to `DATE` (explicit,
  `::date`, the typed literal, and the casts coercion inserts for function arguments and comparisons) into the
  kernel `csv/field.rs::spark_string_to_date`, the one `date_part` and the CSV reader already use, unchanged.
- A Spark-valid literal folds to a `DATE` literal at analysis, so `WHERE d = '…'` prunes as before.
- With ANSI an invalid constant (a literal, or a column a one-input chain binds to one) refuses `CAST_INVALID_INPUT`
  at `simplify`, even over no rows, as Spark's constant folding does; in a `CASE`/`IF`/`COALESCE` branch it waits
  for evaluation. An empty-source `INSERT OVERWRITE` of `CAST('x' AS DATE)` keeps its rows, as Spark does.
- `datetime.rs::invoke_local_dates` reads a string with the same kernel, so `to_date(s)` and `date(s)` answer NULL,
  or `CAST_INVALID_INPUT` with ANSI. One-argument `try_to_date` uses the kernel too.

## Cells closed (machine counts in the evidence directory)

- Step 0 grid (153,856 cells: 25 SQL forms, the DataFrame door, both doors, sessions built LTZ and NTZ, New York,
  Kolkata and UTC, both ANSI modes, four string encodings, Iceberg and Parquet writes read back by Spark, partition
  pruning): 37,467 cells closed, 0 of 89,830 cells that equal Spark moved, and no store where main refused.
- Spark-door scoreboard: 160 cells moved onto Spark (152 of the 154 F01 cells), 0 moved off.
- Prior corpora (unit 2 and 3 grids and replays, DATE-PART-SESSION-ZONE-1, CSV/JSON, the scout's and Fable's
  probes, #1431's and #1440's overwrite attack suites and the #1440 verifier's probes): 0 cells moved off;
  `date_part` and the CSV reader are byte-identical; every overwrite main refused with its rows kept still does,
  unless Spark writes and head stores Spark's rows.
- Partition pruning holds: a string literal folds to a `DATE` literal and Iceberg and Parquet scan one file.
- Cost, one million strings: `CAST` 0.995× main, `year` 1.10× (bar 1.15×).

## Still unlike, by design or out of scope

1. **An invalid literal with ANSI off keeps main's Arrow cast.** `CAST('x' AS DATE)` and the typed literal
   `DATE 'x'` reach the analyzer as the same plan; Spark answers NULL for the first and refuses the second. Main's
   behaviour is kept for both: `CAST('bad' AS DATE)` still refuses, and `CAST('20240615' AS DATE)` still answers
   `2024-06-15`. A typed-literal marker at the SQL door would let the cast answer NULL.
2. **A folded literal is not nullable** (scout F22, 28 `DATE` cells): Spark marks `CAST('…' AS DATE)` nullable and
   `DATE '…'` not; the two are the same plan here. A column cast is nullable, as in Spark.
3. **Widening contexts keep main's cast with ANSI off:** Spark widens `DATE` and `STRING` to `STRING` in `CASE`
   result arms, `IN` lists, `UNION` branches and `INTERSECT`/`EXCEPT`; `greatest`/`least` refuse in both modes.
   With ANSI on, `CASE`, `IN` and `UNION` now read Spark's date.
4. **A year past chrono's range** (beyond ±262,143; Spark reads up to seven digits) refuses with
   `DATETIME_OVERFLOW` from `CAST` and is NULL from `TRY_CAST`, as main refused or answered NULL.
5. **Special strings** `epoch`, `now`, `today`, `yesterday` and `tomorrow`: Spark reads them from a foldable string
   (`to_date('epoch')` is `1970-01-01`); here they have no date (NULL, or `CAST_INVALID_INPUT` with ANSI; main: NULL).
6. **Coercion gaps:** `date_add`, `date_sub`, `last_day` and `next_day` refuse a `STRING` argument, and
   `coalesce`, `if`, `array` and `map` refuse to mix `DATE` and `STRING`; `d IN ('2024-06-15 00:00:00')` with ANSI
   off compares as strings in Spark (0 rows) and as dates here (1 row).
7. **Byte-identical to main, out of scope:** string→`TIMESTAMP` (LTZ and NTZ), `date_format` and `date_trunc` over a
   string (F03), the typed `F.dayname`/`F.monthname` (F13), `to_date`/`try_to_date` with a format and every
   pattern parser (DATETIME-PATTERN-PARSE-1), `date_part`/`EXTRACT` over strings, the CSV and JSON readers, and
   Iceberg partition transforms.
