# DATETIME-PATTERN-PARSE-1 delta 1, measured 2026-11-28 on Spark 4.1.2

Head `08916e344` against main `9df269acb` and the delta-0 head `f5e9fe9bc`.

## F1 grid: a fraction run after a greedy digit chain

3,308 patterns, 26,127 texts: every leading field (`yyyy y yyy u uuuu yy uu M MM d dd H HH h hh m mm s ss D DD DDD`)
with its chain, every separator variant, fraction widths 0 and 1-9, texts from the bare prefix to one digit past
full width; `to_timestamp`, `to_date`, `try_to_date` with ANSI off and a 1,329-cell `to_timestamp` sample with ANSI
on.

- **Rule.** Spark refuses every text when an `S` run of width 2 or more is reached, with no literal between, through
  digit fields from a field it reads without a width bound (`yyyy`, `y`, `yyy`, one-letter `M d H h m s`): 152 of 152
  such patterns. A chain led by a bounded field parses (808 of 808), as does a width-1 `S` (222 of 222).
- **F1 family cells:** main 3,984 of 4,320 equal Spark, delta 0 1,548, **delta 1 4,320**; ANSI on 78 / 44 / **85**
  of 85.
- Main to delta 1: **0 cells moved off Spark** on the grid. Delta 0 to delta 1 changes F1-shaped cells only.
- Under ANSI on the class matches and the index can differ: Spark reports index 0 when `yyyy` reads more than four
  digits, RePark the fraction's start.
- Off Spark outside the family, head equal to main on every cell: one-letter or `y` / `yyy` leads whose fixed
  followers Java reserves (1,728 cells; RePark refuses, Spark parses), the `D` letters this parser does not read
  (4,830), and `u`, which Spark refuses as a pattern (16,794).

## The verifier's sweep, re-run

3,259 text/pattern pairs × 12 forms × 8 sessions (New York, UTC, Kolkata, Los Angeles; LTZ, built NTZ, runtime
NTZ; both ANSI modes), the `F.expr` and typed doors in three sessions. Main re-run equals the verifier's main
byte-for-byte.

| Measure | Cells | Result |
| --- | ---: | --- |
| The verifier's F1 select cells | 288 | 288 EQUAL |
| F1 NTZ-session cells where delta 0 had a value and Spark none | 24 | 24 NULL, main's result type |
| F2 twin failures / no-twin stores (`from_csv`) | 52 / 504 | all equal main |
| Options doors (`from_csv`, `from_json` with `timestampFormat` / `dateFormat`) | 103,936 | all equal main: 49,396 default, 23,324 built NTZ, 31,216 runtime NTZ |
| head ≠ main | 59,024 | 50,294 moved on, **0 moved off**, 1,690 changed but unlike, 6,888 NTZ family |
| NTZ-family select cells, twin check | 6,888 | 6,888 pass, 0 skipped |

The 1,690 changed-but-unlike cells: 1,576 stray-`]` cells in an NTZ session or `to_timestamp_ntz` (both refuse,
the class differs, out of scope), 60 F1 cells in an NTZ session answering Spark's NULL with main's result type,
and 54 unterminated-quote cells over a NULL input (Spark answers NULL; main and head raise). No NEW-WRONG cell in an
LTZ session.

**Writes** (Iceberg `INSERT … SELECT`, `INSERT VALUES`, CTAS, `MERGE`, Parquet; `DATE`, `TIMESTAMP`,
`TIMESTAMP_NTZ`; New York LTZ, New York built NTZ, Los Angeles runtime NTZ, Kolkata LTZ with ANSI on; read back on
Spark): 165 tables written by all three engines, 35 refused by all three (the 21 + 14 delta 0 wrote). Every stored
F1 row (495) stores Spark's value. No stored row differs from Spark where main matches it. NTZ-session rows off
Spark: 416, of which 360 equal main's twin (value and column type, `to_timestamp_ltz` and runtime NTZ included) and
56 equal main.

**Replay against the delta-0 head:** every changed sweep cell is F1 (763, `yyyyMMddHHmmssSSS`), F2 (6,896
`from_csv` cells) or C1 (1,920 unterminated-quote cells).

## Prior corpora against main

- Step 0, 71,532 cells: EQUAL 22,898 → 50,766, moved on 30,733 (31,819 at delta 0), **moved off 0**. Changed from
  delta 0: 1,440 `from_csv` / `from_json` option cells, back on main's answer, and 420 unterminated-quote cells.
- Scoreboard, 51 lanes, 16,645 cells: EQUAL 9,033 → 9,223, moved on 190, **moved off 0**, changed 12; delta 0 to
  delta 1: 0 changed.
- `classify_corpora.py` and the replay, wv, grid, cancel, fexprn, ntzwiden, d1, csvjson, dim and scout corpora:
  0 cells differ from delta 0 apart from 190 Kolkata time-only cells carrying the run date (each pair one day
  apart) and 10 csvjson / dim cells with no Spark key; 0 moved off.

**Cost:** `to_timestamp(s, 'yyyy-MM-dd HH:mm:ss.SSSSSS')` over 1,000,000 rows, two rounds of 11: median main
0.0760 / 0.0715 s, head 0.0754 / 0.0676 s; 0.97× (bar 1.15×). [cost.json](cost.json).
