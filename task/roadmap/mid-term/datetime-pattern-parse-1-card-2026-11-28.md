# DATETIME-PATTERN-PARSE-1 — the shared Java-pattern parser reads Spark's fraction runs and optional sections

**Rating:** S1 (owner, 2026-11-28). **Base:** main `862d7155a` (product tree of `9df269acb`). **Parent:** the
FNP-11B parser card D-1 ([fnp-11b ledger](../../ledgers/staging/fnp-11b-ledger.md)), the `java_datetime.rs` row of
[crates/repark-functions/src/map.md](../../../crates/repark-functions/src/map.md). Scout family F02 of the
2026-11-28 `dates` lane audit. Evidence: [task/wo/datetime-pattern-parse-1/evidence/](../../wo/datetime-pattern-parse-1/evidence/).

## Defect

Every function that parses with a format (`to_timestamp`, `to_date`, `unix_timestamp`, `to_unix_timestamp`,
`to_timestamp_ltz`, `to_timestamp_ntz`, `try_to_timestamp`, `try_to_date`) refused text Spark 4.1.2 reads. The
`from_csv` `timestampFormat` / `dateFormat` options share the parser and keep main's parse (delta 1, below);
`from_json` and the readers refuse those options:

- an `S` run of width *n* took exactly *n* digits (Spark takes 1 to *n*);
- `[` / `]` were literals, not optional sections (Spark nests them, runs an unclosed `[` to the end, and refuses a
  stray `]` with `DATETIME_PATTERN_RECOGNITION`, `try_` forms included, for a non-NULL row);
- `try_to_date` with a format had its own date-only tokenizer, NULL for any pattern with a time field.

Main answered NULL, or `CANNOT_PARSE_TIMESTAMP` under ANSI, and stored NULL rows: `INSERT … SELECT
to_timestamp(x, 'yyyy-MM-dd[ HH:mm:ss]')` into Iceberg stored `[NULL, NULL, NULL]` where Spark stores
`[2024-02-29 00:00:00, 2024-02-29 03:04:05, NULL]`.

## Fix

`java_datetime/walk.rs` (new; the parent file is at its 1000-line ceiling) walks the tokens with a section stack,
takes 1 to *n* fraction digits, rolls a failed section back, fails a section that re-parses a field with a
different value, and keeps main's literal brackets and exact-width fractions for a pattern with a token the
parser cannot read (the zone letters) or a digit run Spark reads greedily across a section boundary.
`parse_wall_or_null` raises a stray `]` on the first non-NULL row. `try_to_date`'s two-argument arm is
`to_date_with_format` with ANSI off; its 207-line tokenizer is deleted. 309 product lines added, 290 deleted (the
owner accepted the 309 and the `parse_wall_or_null` seat on 2026-11-28).

**Delta 1** (owner, 2026-11-28: "fix the yyyy fraction chain and keep main's parser on the CSV/JSON options
path"), 46 product lines added:

- **F1:** an `S` run of width 2 or more reached, with no literal between, through digit fields from a field Spark
  reads without a width bound (`yyyy`, `y`, `yyy`, one-letter `M d H h m s`) refuses every text, as Spark does
  (`walk::starve_fractions`): `yyyyMMddHHmmssSSS`, `yyyyMMddHHmmssSS`, `yyyyMMddSSS`. A chain led by a bounded field
  (`yyMMddHHmmssSSS`, `HHmmssSSS`, `yyyy-MM-dd HHmmssSSS`) and a width-1 `S` parse as before. Measured on a
  3,308-pattern grid: [delta1.md](../../wo/datetime-pattern-parse-1/evidence/delta1.md).
- **F2:** `csv.rs::stamp_parsers` compiles through `java_datetime::compile_exact_java_pattern`, main's fixed-width
  parse with literal brackets, so `from_csv` answers exactly main's value in every session. The only options-path
  callers are `csv.rs::parse_dated_token` and `parse_stamp_token`, fed by `stamp_parsers` from
  `csv/from_csv.rs`; `from_json` and the CSV / JSON readers refuse the options.
- **C1:** an unterminated quote refuses with Spark's
  `[INVALID_DATETIME_PATTERN.WITH_SUGGESTION] Unrecognized datetime pattern: '…'` text in every form.

## Measured (2026-11-28, Spark 4.1.2)

- Step 0, 71,532 cells (8 functions × 7 doors, `from_csv` / `from_json`, NULL formats and inputs, the `S`×1-9 by
  0-10-digit grid, 110 named pairs, New York / Kolkata / UTC, both ANSI modes, LTZ and NTZ sessions, four string
  encodings, mixed columns, Iceberg and Parquet writes read back on Spark): EQUAL 22,898 → 50,766; moved on 30,733
  (31,819 before delta 1, which returns the option cells to main's answer); **moved off 0**.
  [counts](../../wo/datetime-pattern-parse-1/evidence/step0_counts.json).
- Spark-door scoreboard, 51 lanes: moved on 190, **moved off 0**; the 198 F02 cells: 186 EQUAL, 12
  NULLABILITY-ONLY with Spark's value. [comparison](../../wo/datetime-pattern-parse-1/evidence/scoreboard_main_to_head.md).
- Prior corpora (unit 2's step 0, the ltzcast / ntzwiden / fexpr replay suites, fexprn, csvjson, dim, the scout
  pattern probe): 0 moved off.
- The verifier's sweep at delta 1 (3,259 pairs × 12 forms × 8 sessions, three doors, Iceberg and Parquet writes):
  0 moved off; every F1 cell and stored row on Spark's answer; every options-door cell equal to main.
  [delta1.md](../../wo/datetime-pattern-parse-1/evidence/delta1.md).
- Cost, `to_timestamp(s, 'yyyy-MM-dd HH:mm:ss.SSSSSS')` over 1,000,000 rows: 0.97× main at delta 1 (bar 1.15×).
  [cost](../../wo/datetime-pattern-parse-1/evidence/cost.json).

## The NTZ-session exception (owner's words)

The owner's word (2026-11-28): "Except by family: in a session built with NTZ, `to_timestamp` and
`try_to_timestamp` with a pattern keep main's type and main's shifted store for newly parsed text. Anything else
moved or wrongly stored fails." Widened the same day (the owner said "I agree"): "Widen DATETIME-PATTERN-PARSE-1's
exception to every pattern form in any NTZ session, built or runtime, if all 2,924 cells match main's answer for
the same value."

"Every pattern form" is the 8 functions above. The `from_csv` options are not in the family: delta 1 keeps them on
main's parse, equal to main on all 103,936 option cells of the sweep in default, built NTZ and runtime NTZ
sessions.

29,568 cells (8 forms × 22 texts × selects, `INSERT … SELECT`, `INSERT VALUES` into `TIMESTAMP_NTZ` and
`TIMESTAMP`, CTAS × built NTZ, built LTZ, runtime NTZ × New York, Kolkata, Los Angeles, UTC × both ANSI modes, read
back on Spark): EQUAL 25,060, SAME-AS-MAIN 1,584, NEW-WRONG 2,924, OTHER-MOVED 0. Re-measured at delta 1 on the
verifier's sweep: no NEW-WRONG cell and no wrong store in an LTZ session; the 6,888 NTZ-family select cells and
the 360 NTZ-session stored rows off Spark (`to_timestamp_ltz` and runtime NTZ included) all equal main's twin. [classes](../../wo/datetime-pattern-parse-1/evidence/ntz_session_store_classes.md).

| Session | Form | NEW-WRONG | SAME-AS-MAIN | Twin check pass |
| --- | --- | ---: | ---: | ---: |
| built NTZ | `to_timestamp` | 816 | 240 | 816 of 816 |
| built NTZ | `try_to_timestamp` | 816 | 240 | 816 of 816 |
| built NTZ | `to_timestamp_ltz` | 408 | 120 | 408 of 408 |
| runtime NTZ | `to_timestamp` | 432 | 136 | 432 of 432 |
| runtime NTZ | `try_to_timestamp` | 432 | 136 | 432 of 432 |
| runtime NTZ | `to_timestamp_ntz` | 12 | 8 | 12 of 12 |
| runtime NTZ | `to_date` / `try_to_date` | 8 | 0 | 8 of 8 |
| runtime NTZ | unix forms | 0 | 352 | — |
| built LTZ | unix forms | 0 | 352 | — |

The twin check ran each NEW-WRONG cell's operation on main with Spark's value written as a text main already
parses (exact-width fraction): **2,924 of 2,924** equal head's answer, in result type, CTAS column type and the
stored value read back on Spark. Ids and twins:
[ntz_session_twin_cells.tsv.gz](../../wo/datetime-pattern-parse-1/evidence/ntz_session_twin_cells.tsv.gz);
table: [ntz_session_twin_check.md](../../wo/datetime-pattern-parse-1/evidence/ntz_session_twin_check.md).

**Owner of those cells:** unit 2's NTZ batch (the NTZ-session type work: `to_timestamp`'s result type and the
`TIMESTAMP` column type under a built or runtime `timestampType=TIMESTAMP_NTZ`, and the LTZ-to-NTZ store).

## Pins

[test_datetime_pattern_parse_1.py](../../../python/repark/tests/timestamps/test_datetime_pattern_parse_1.py) with
its Spark oracle: 123 TARGET cells (red on main, green on head), 205 PROTECTED cells (green on both; the §1
controls, one default-session `TIMESTAMP_NTZ` store per form, and delta 1's F1 cells that main already answered as
Spark does), and two twin pins (built NTZ, runtime NTZ) asserting the newly parsed text answers as its twin does and as the
field `main_twin` records; in the built-NTZ pin that field holds Spark's `2024-06-15 12:34:56.5`. Delta 1 adds 81:
`yyyyMMddHHmmssSSS` with 15, 16 and 17 digits and `yyyyMMddSSS` in all 8 functions in a default and a built-NTZ
session (`to_timestamp` / `try_to_timestamp` there as a `TIMESTAMP_NTZ` store), with ANSI on (class only), the
bounded `yyMMddHHmmssSSS` / `HHmmssSSS` chains, two `from_csv` cells where main equals Spark, and the unterminated
quote. Rust: `java_datetime::walk::tests::*`, `try_invert::convert::tests::
try_to_date_parses_time_bearing_and_year_less_patterns`; ten mutants, each killed
([mutants.json](../../wo/datetime-pattern-parse-1/evidence/mutants.json)).

## Out of scope, unchanged

- Zone letters in a parse pattern (`X`, `XXX`, `Z`, `z`, `VV`, `O`): byte-identical to main. Next unit on this seat.
- A Spark-greedy digit run across a section boundary (`yyyyMMdd[HHmmss]`, `[yyyy][MM]`, `yyyy-M-d[HH]`) keeps
  main's behaviour; `yyyyMMdd[HHmmss]` over `20240229` stays unfixed.
- `to_timestamp_ntz` and NTZ sessions name a stray `]` `DATETIME_PATTERN_RECOGNITION` where Spark says
  `INVALID_DATETIME_PATTERN.WITH_SUGGESTION` (both refuse; `timestamp_ltz_ntz.rs`).
- `YYYY`, an unterminated quote or an illegal letter with an all-NULL input still raises on main's `to_timestamp`
  family (Spark answers NULL).
- The `from_csv` `timestampFormat` / `dateFormat` options keep main's parse (delta 1): exact-width fractions,
  literal brackets, and main's value for a full-width `yyyyMMddHHmmssSSS` text Spark refuses.
- Under ANSI on, an F1 refusal names Spark's class; Spark's index is 0 when `yyyy` reads more than four digits,
  RePark's the fraction's start.
- Java's width reservation for a one-letter or `y` / `yyy` lead (`Mdd` over `310`), the `D` letters, and `u`
  (Spark refuses every `u` pattern): unchanged from main ([delta1.md](../../wo/datetime-pattern-parse-1/evidence/delta1.md)).
- A dictionary-encoded string column ignores the format in `to_timestamp` / `to_date` / `unix_timestamp` and fails
  in `to_timestamp_ntz`; `from_json` with an options map refuses.
- The formatter (`date_format`, F04), `spark.sql.legacy.timeParserPolicy` (F06), the typed `F.to_unix_timestamp`
  `NOT_ITERABLE` (F05; its three cells stay REFUSED), default no-format parsing, week-based `Y`, the CSV/JSON
  reader options.
