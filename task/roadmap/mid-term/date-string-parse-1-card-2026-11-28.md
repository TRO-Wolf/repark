# DATE-STRING-PARSE-1 — a string becomes a `DATE` by Spark's rule

**Severity:** S1 (main stores a wrong `DATE` and filters wrong rows). Owner word 2026-11-28: it merges before unit 2's
NTZ batch. Size: the owner accepted 288 product lines (2026-11-28); the empty-source overwrite fix brought
it to 379 added, 7 deleted, and the extra lines are with the owner. Delta 1, design (e): 329 added, 7 deleted against
main (56 added, 106 deleted against `0701ed16c`). Delta 2: 15 added, 10 deleted against `4f17a52c8`; 334 added, 7
deleted against main `1cd3bbb4c`. Delta 3: 13 added, 2 deleted against `21e47dc11` (fence 15); 345 added, 7 deleted
against main `855555b49`. Parent: TIMESTAMP-NTZ-STRING-PARSE-1 (unit 2), which lists DATE strings as this candidate; scout family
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
  rejects keeps Arrow's value (NULL for `'x'`, main's answer). One-argument `try_to_date` uses the kernel too. A day
  outside chrono's range from a one-argument `to_date` of a string is NULL in both ANSI modes, main's answer, and
  the one-argument `to_date` literal arm sends such a day to Arrow's value as it does a rejected text (delta 2, F2).
- Every row of every `VALUES` node under an `INSERT INTO` or `INSERT OVERWRITE` keeps main's Arrow cast, through any
  operator and inside `IN`, `EXISTS` and scalar subqueries (delta 2, verifier F1). DataFusion's planner casts those
  rows to the target's column types by position; that is main's own bug and its own unit, so where main stores a
  wrong value from a `VALUES` source, head keeps main's answer and neither fixes nor widens it.
- Withdrawn: the claim that an invalid constant "refuses `CAST_INVALID_INPUT` at `simplify`, even over no rows". An
  invalid literal now refuses as main does, with Arrow's text, before anything is pruned (verifier F2, B3).

## Delta 2 (2026-11-30): the verifier's F1, F2, B1, C1-C3

The owner approved delta 2 as an exception to the last-round rule (2026-11-29). Measured against main `1cd3bbb4c`, main
re-run the same night, every write read back on Spark 4.1.2:

- **F1, Fable's 16 shapes** (`DATE` column, `'2024-06-15 12:34'`: `star`, `cols`, `paren`, `where`, `order`, `limit`,
  `distinct`, `nested`, `nested_cols`, `union_vals`, `cte_post`, `join`, `expr`, `agg`, `collist`, `collist_rev`):
  `4f17a52c8` stored `(9, 2024-06-15)`; head now refuses and keeps the seed, as Spark and main do, in New York and
  UTC with ANSI on and off (64 of 64 cells). Fable's whole shape probe (4 types, 27 shapes) and the subquery and join
  shapes: 696 cells, 0 off Spark against main, head unlike main in 24 (below).
- **F2:** `typeof(to_date('+1000000-01-01'))`, `to_date('262143-12-31')`, `WHERE to_date('+1000000-01-01') = d` and
  the column forms answer as Spark and main do; the verifier's `rprobe` is 0 off (was 54), `eprobe` 0 off (was 12).
- **Replays:** step 0 153,856 cells, 37,065 on, 0 off, 0 new stores; the verifier's probes 0 off; guard corpora 30
  on, 0 off, 0 lost refusals, 0 new false refusals, 0 false acceptances; prior corpora 39,093 cells, 0 differ from main; scoreboard 16,645 cells, 161 on, 0 off, 0 changed-unlike; cost over one million strings, four runs per side, `CAST` 1.05x and `year` 1.07x main (bar 1.15x).

## Delta 3 (2026-11-30): N1 closed

Owner, 2026-11-30: "delta 3 is approved as an exception: N1's fix and its pins only, fence 15 product lines, fresh
builder, then a narrow re-check by a fresh verifier." Measured against main `855555b49`, main re-run the same day,
every write read back on Spark 4.1.2.

- **N1:** with ANSI off, coercion casts a string `IN`/`NOT IN` subquery's top projection to `DATE`; that cast now keeps
  main's Arrow cast (`string_date.rs::keep_projection`), as `IN` lists and `UNION` branches already did. An offset
  text no longer matches the local day that neither Spark (texts) nor main (the UTC day) matches; the
  `'2024-06-15 12:34'` cells of card line 3 return to main's refusal. With ANSI on head still reads Spark's day.
- **Step 2's grid** (`DATE` column against a `STRING` source; New York, UTC and Los Angeles with ANSI off, New York
  with ANSI on; three offset texts and two controls; `IN`, `NOT IN`, `(d, k) IN`, `= ANY`, `INTERSECT`, `EXCEPT`,
  `UNION`, `least`, `greatest` as a read and through `INSERT INTO`, `INSERT OVERWRITE`, CTAS, `DELETE`, `MERGE …
  DELETE` and `UPDATE`; static `PARTITION` writes): 1,700 cells. At `21e47dc11`: 239 unlike both (195 wrong stores)
  and 62 off Spark against main (48 stores). Besides N1 it found `= ANY` over a string subquery (Spark refuses the
  syntax in both modes; `keep_projection` now covers it in both), a scalar subquery argument of `greatest`/`least`
  (Spark refuses `DATA_DIFF_TYPES`; a kept scalar subquery keeps its cast), and, with ANSI on, a `UNION` inside a
  `MERGE` source that refused on field metadata (the call's field now keeps its argument's metadata, as a `Cast`
  does). At head: 0 unlike both, 0 off; 128 head ≠ main cells, all equal to Spark (`ny_t` set operations, the
  `PARTITION` insert, the `MERGE` union). Multi-column `IN` refuses on main and head (`Too many columns`).
- **Replays:** the last verifier's `tprobe` (1,440; 352 unlike → main's answer), `aprobe` (1,608; 2 cells back to
  main's refusal: `r_in_sub` of `'x'` without ANSI), `eprobe`, `rprobe`, `fprobe`, `vprobe` (4 cells back to main's
  refusal: `in_sub` of `'2024-06-15 12:34'` without ANSI) and `pinprobe`: 0 off. Guard corpora 2,928 cells: 30 on,
  0 off, 0 lost refusals, 0 new false refusals, 0 false acceptances. Scoreboard 16,645 cells: 161 on, 0 off, 0
  changed-unlike (0 moved against delta 2's head).
- **Cost** (one million strings, 20 alternating process runs per side under one exclusive hold, each the median of 9):
  `CAST` 1.116x main (per run 1.00-1.28), `year` 1.085x (0.98-1.34); rows equal (bar 1.15x).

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
   digits and answers the date), measured at delta 2 in both ANSI modes: `CAST(s AS DATE)` and `year(s)` of a column
   refuse `DATETIME_OVERFLOW` (main: Arrow's cast error); a literal in `CAST` or `year` keeps main's Arrow refusal;
   `TRY_CAST`, `to_date` of a literal or a column, and `date(s)` without ANSI are NULL, as on main; `date(s)` with
   ANSI refuses `CAST_INVALID_INPUT`, as on main. `to_date` is the verifier's C3: reads only, head equals main.
5. **Special strings** `epoch`, `now`, `today`, `yesterday` and `tomorrow`: Spark reads them from a foldable string
   (`to_date('epoch')` is `1970-01-01`); here they have no date (NULL, or `CAST_INVALID_INPUT` with ANSI; main: NULL).
6. **Coercion gaps:** `date_add`, `date_sub`, `last_day` and `next_day` refuse a `STRING` argument, and
   `coalesce`, `if`, `array` and `map` refuse to mix `DATE` and `STRING`; `d IN ('2024-06-15 00:00:00')` with ANSI
   off compares as strings in Spark (0 rows) and as dates here (1 row).
7. **Byte-identical to main, out of scope:** string→`TIMESTAMP` (LTZ and NTZ), `date_format` and `date_trunc` over a
   string (F03), the typed `F.dayname`/`F.monthname` (F13), `to_date`/`try_to_date` with a format and every
   pattern parser (DATETIME-PATTERN-PARSE-1), `date_part`/`EXTRACT` over strings, the CSV and JSON readers, and
   Iceberg partition transforms.

## Card lines (split rule and twin rule, deltas 2 and 3)

1. **Twin cells** (twin rule of 2026-11-29; twin `'2024-06-15'`, Spark gives the cell and the twin one answer, head's
   cell equals main's twin): `CTAS … nvl(CAST(t AS DATE), DATE'2024-01-01')` types `v` as `string`
   ([NVL-TYPE-COERCION-2](nvl-type-coercion-2-card-2026-10-02.md)); `INSERT … GROUP BY ROLLUP(id)` over an empty
   table stores a row ([GSET-EMPTY-1](cards-2026-11-29/gset-empty-1-card-2026-11-29.md)). The `GROUP BY 1` constant
   cells ([GROUPBY-CONST-EMPTY-1](groupby-const-empty-1-card-2026-11-29.md)) equal Spark since #1451 merged.
2. **`to_date` of a year past chrono's range** (verifier C3): Spark reads the date; main and head answer NULL.
3. **A `DATE` column `IN` a string subquery without ANSI:** Spark widens to `STRING` and compares texts; main compares
   dates with Arrow's cast. Since delta 3 head keeps main's cast there, so every door equals main
   ([IN-SUBQUERY-DATE-STRING-1](in-subquery-date-string-1-card-2026-11-30.md)).
4. **Handed back by delta 2:** a `VALUES` text under an insert that Spark reads through its own coercion keeps main's
   answer: `… UNION ALL SELECT id, c FROM t` (Spark widens and stores). Since main's #1458 (VALUES-POSITION-CAST-1)
   plans an `INSERT INTO`'s `VALUES` source alone, the delta 2 keep no longer reaches a comparison in its subquery:
   `EXISTS`, scalar and join comparisons equal Spark in both ANSI modes, and `IN` equals Spark with ANSI on (without
   ANSI, line 3). Refresh of 2026-12-13, New York, five texts, live on Spark 4.1.2: 100 cells against main
   `594b758e1`, 33 moved on, 0 off. The pin `d2_values_in_subquery` now expects Spark's rows.
5. **A static `PARTITION` overwrite of an offset text** (split rule, main's wrong store kept; delta 3 step 2, New York,
   UTC and Los Angeles with ANSI off and New York with it): `INSERT OVERWRITE tp PARTITION (d =
   '2024-06-15T23:00:00-08:00') SELECT 9` replaces the 2024-06-16 partition (`'…+05:30'`: 2024-06-14), where Spark
   replaces 2024-06-15; head equals main. The `INSERT INTO … PARTITION` form equals Spark.
