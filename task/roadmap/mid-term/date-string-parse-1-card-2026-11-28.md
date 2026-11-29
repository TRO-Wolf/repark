# DATE-STRING-PARSE-1 — a string becomes a `DATE` by Spark's rule

**Severity:** S1 (main stores a wrong `DATE` and filters wrong rows). Owner word 2026-11-28: it merges before unit 2's
NTZ batch. Size: the owner accepted 288 product lines (2026-11-28); the empty-source overwrite fix brought
it to 379 added, 7 deleted, and the extra lines are with the owner. Delta 1, design (e): 329 added, 7 deleted against
main (56 added, 106 deleted against `0701ed16c`). Parent: TIMESTAMP-NTZ-STRING-PARSE-1 (unit 2), which lists DATE strings as this candidate; scout family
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

## The fix (delta 1, design (e), 2026-11-29)

The rule changes what a date text parses to; it never changes whether a statement refuses over a constant, nor the
empty-source overwrite guard's verdict.

- `crates/repark-functions/src/spark_string_timestamp/string_date.rs::SparkStringDateCast`, an analyzer rule right
  after `type_coercion` in `registration::analyzer_rules`, turns a `CAST`/`TRY_CAST` from a string column to `DATE`
  (explicit, `::date`, and the casts coercion inserts for function arguments and comparisons) into the kernel
  `csv/field.rs::spark_string_to_date`, the one `date_part` and the CSV reader already use, unchanged.
- A string literal is rewritten only where the kernel gives a day and Arrow's cast gives another day or none
  (`'2024-06-15 12:34'`, an offset text): it becomes `__repark_string_to_date__(<literal>)`, which DataFusion's
  constant evaluator folds to a `DATE` literal before the scan, so `WHERE d = '…'` prunes as before. Every other
  literal keeps main's Arrow `Cast` in both ANSI modes: `'x'` keeps main's plan-time refusal and its text in every
  position, `DATE '2024-01-01'` keeps main's plan, and `'20240615'` keeps main's date.
- `string_date_cast_parts` lets `repark-spark`'s `insert_overwrite.rs::expr_has_unsafe_cast` judge the non-`TRY`
  call as the cast it replaced, so an empty-source `INSERT OVERWRITE` of a string-to-`DATE` cast refuses with its
  rows kept, as on main.
- With ANSI the call refuses `CAST_INVALID_INPUT` at `simplify` for a string literal the kernel and Arrow both
  reject (a column the optimiser binds to a literal), as DataFusion refuses main's failed literal `Cast`.
- `datetime.rs::invoke_local_dates` reads a string with the same kernel, so `to_date(s)` and `date(s)` of a column
  answer NULL, or `CAST_INVALID_INPUT` with ANSI. With ANSI a one-argument `to_date` of a string literal the kernel
  rejects keeps Arrow's value (NULL for `'x'`, main's answer). One-argument `try_to_date` uses the kernel too.
- The row casts of an `INSERT … VALUES` keep main's Arrow cast (verifier F1).
- Withdrawn: the claim that an invalid constant "refuses `CAST_INVALID_INPUT` at `simplify`, even over no rows". An
  invalid literal now refuses as main does, with Arrow's text, before anything is pruned (verifier F2, B3).

## Cells closed (machine counts in the evidence directory)

- Spark rule grid (6,157 cells, 4,911 ANSI-on cells with a Spark answer): 2,762 equal to Spark (main 2,591; Fable's
  prediction 2,756), 171 moved on, 0 moved off, 0 writes where main refuses that are not Spark's. ANSI off: 208 of
  1,073 equal (main 159), 0 moved off.
- Step 0 grid (153,856 cells: 25 SQL forms, the DataFrame door, sessions built LTZ and NTZ, New York, Kolkata and
  UTC, both ANSI modes, four string encodings, Iceberg and Parquet writes read back by Spark, partition pruning):
  37,065 cells closed, 0 of 89,830 cells that equal Spark moved, and no store where main refused.
- Spark-door scoreboard: 161 cells moved onto Spark, 0 moved off.
- Overwrite-guard corpora (2,928 cells): 30 moved on, 0 off, 0 lost refusals, 0 new false refusals, 0 false
  acceptances. Prior corpora (39,093 cells): 0 differ from main. The PR verifier's probes (10,296 cells, NUL texts skipped on both sides): 0 off.
- Cost, one million strings, four runs per side: `CAST` 1.08× main, `year` 1.06× (bar 1.15×; B2: the earlier
  0.995× was measured before the fold UDF).

## Handed back to main's answer (their own unit, not a bar for this merge)

Design (e) returns these to main's answer, where Spark differs (grid: 1,661 cells that equal Spark at `0701ed16c`;
step 0: 978):
1. **A shielded or dead invalid constant:** `coalesce(CAST('x' AS DATE), d)`, `CASE WHEN 1 = 0 THEN CAST('x' AS
   DATE) END`, in every position. Spark answers; main refuses at planning.
2. **A text Arrow parses and Spark rejects, as a constant:** `CAST('20240615' AS DATE)`,
   `'2024-06-15t12:00:00'`. Spark refuses with ANSI (NULL without); main answers `2024-06-15`.
3. **`to_date` of an invalid literal with ANSI:** `to_date('x')`. Spark refuses `CAST_INVALID_INPUT`; main NULL.
4. **An empty-source overwrite of a string-to-`DATE` cast:** `INSERT OVERWRITE t SELECT id, CAST(CAST(id AS STRING)
   AS DATE) FROM empty`, and of a Spark-valid constant. Spark writes no rows; main's guard refuses and keeps them.

## Still unlike, by design or out of scope

1. **An invalid literal with ANSI off keeps main's Arrow cast.** `CAST('x' AS DATE)` and the typed literal
   `DATE 'x'` reach the analyzer as the same plan; Spark answers NULL for the first and refuses the second. Main's
   behaviour is kept for both: `CAST('bad' AS DATE)` still refuses, and `CAST('20240615' AS DATE)` still answers
   `2024-06-15`. A typed-literal marker at the SQL door would let the cast answer NULL.
2. **A literal Arrow reads as Spark does keeps main's non-nullable `Cast`** (scout F22): Spark marks `CAST('…' AS
   DATE)` nullable and `DATE '…'` not; the two are the same plan here. A column cast, and a literal the kernel
   rewrites, are nullable, as in Spark.
3. **Widening contexts keep main's cast with ANSI off:** Spark widens `DATE` and `STRING` to `STRING` in `CASE`
   result arms, `IN` lists, `UNION` branches and `INTERSECT`/`EXCEPT`; `greatest`/`least` refuse in both modes.
   With ANSI on, `CASE`, `IN` and `UNION` now read Spark's date.
4. **A year outside chrono's range** (after +262,142; `'262143-12-31'` already overflows; Spark reads up to seven
   digits): a column refuses `DATETIME_OVERFLOW` from `CAST` and is NULL from `TRY_CAST`; a literal keeps main's
   Arrow refusal.
5. **Special strings** `epoch`, `now`, `today`, `yesterday` and `tomorrow`: Spark reads them from a foldable string
   (`to_date('epoch')` is `1970-01-01`); here they have no date (NULL, or `CAST_INVALID_INPUT` with ANSI; main: NULL).
6. **Coercion gaps:** `date_add`, `date_sub`, `last_day` and `next_day` refuse a `STRING` argument, and
   `coalesce`, `if`, `array` and `map` refuse to mix `DATE` and `STRING`; `d IN ('2024-06-15 00:00:00')` with ANSI
   off compares as strings in Spark (0 rows) and as dates here (1 row).
7. **Byte-identical to main, out of scope:** string→`TIMESTAMP` (LTZ and NTZ), `date_format` and `date_trunc` over a
   string (F03), the typed `F.dayname`/`F.monthname` (F13), `to_date`/`try_to_date` with a format and every
   pattern parser (DATETIME-PATTERN-PARSE-1), `date_part`/`EXTRACT` over strings, the CSV and JSON readers, and
   Iceberg partition transforms.
