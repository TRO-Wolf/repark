# Card STRING-CAST-SILENT-1: a string cast answers a silent zero, a silent NULL or a stored wrong value where Spark answers or refuses

**Date:** 2026-11-16. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's rulings of 2026-11-16. **Sources:** the 2026-11-16 string-cast sizing report, its sections 0 to 5 (held outside the repository, so its raw cells are not committed), and question 3 of the owner questions in the step 0 sketch of CAST-LITERAL-UNWRAP-1, [sketch.md](../../wo/cast-literal-unwrap-1/sketch.md).

**Status:** ruled 2026-11-16; the store slice (seat S3) built 2026-12-01 on lane branch `fix/string-cast-silent-1-store`, READY_FOR_GATES (see "The store slice (2026-12-01)" below). **Label-blocking** until that slice merges (the owner, 2026-12-01). The owner, 2026-11-16, about 16:25, verbatim: "adopt Fable's, run the string-cast sizing", which adopted the four side cards of CAST-LITERAL-UNWRAP-1 step 0 (question 6). The owner, 2026-11-16, about 17:05, verbatim: "go with your recommendation, merge 1343", on question 3. The recommendation it adopts:
1. the silent half blocks the scoped label ICE-V2-FLAT-AWS-LABEL-1, at S1;
2. the loud refusals do not block it: [STRING-CAST-LENIENT-1](string-cast-lenient-1-card-2026-11-16.md) is carded S2, and the label text lists those refusals as exclusions;
3. one build covers both, queued at the end of the current blocker list, after [SIGNED-ZERO-UPDATE-IN-LIST-1](signed-zero-update-in-list-1-card-2026-11-15.md). If it lands before the label, the exclusions drop.

**Severity: S1, label-blocking (the silent half).**

## Silent cells

Report section 5, "Which give a wrong value or NULL silently?", with Spark's answer and main's answer for each. Spark 4.1.2 is the oracle. Main's product tree at `cb7d3943` is the measured base; main at `6eea676d` has the same crate and Python trees.

| Cell | Spark 4.1.2 | RePark main |
|---|---|---|
| `CAST('' AS DECIMAL(10,2))`, and `TRY_CAST` of the same text | NULL with ANSI off; raises with ANSI on | `0.00` in both modes (`0E-18` at scale 18). Observed four times: the dense grid in both modes, the DataFrame door and the native literal. |
| `CAST('20260105' AS DATE)` and `TRY_CAST` of the same text | NULL with ANSI off; raises with ANSI on | `2026-01-05` in both modes |
| `TRY_CAST` of a whitespace text to TINYINT, SMALLINT, INT or BIGINT, for example `' 1'` (five texts in the class) | `1` | NULL in both modes. `CAST` of the same text refuses instead (see STRING-CAST-LENIENT-1). |
| `TRY_CAST` of a whitespace text to FLOAT or DOUBLE | `1.0` | NULL in both modes |
| `TRY_CAST` of a padded DATE text with ANSI off: `' 2026-01-05'`, `'2026-01-05 '`, `'2026'`, `'2026-01'`, `' 2026-01-05 10:00:00'`, `'2026-01-05 10:00'` | the date | NULL, silently |
| `CAST` and `TRY_CAST` of a padded TIMESTAMP_NTZ text with ANSI off: `' 2026-01-05 10:00:00'`, `'2026-1-5'`, `'2026-01-05 10:00'`, `'2026-01-05 '`, `'2026'`, `'2026-01'` | answers | NULL, silently. With ANSI on, main refuses instead. |
| `INSERT ... SELECT s` of a text into a FLOAT or DOUBLE column, with ANSI off | refuses (`CANNOT_SAFELY_CAST`) in both modes | stores every row of the eight-text sample: the parsed values, and NULLs for the junk texts |
| `INSERT INTO t VALUES (1, '42')` into an INT column (added 2026-11-23 from the STRING-CAST-LENIENT-1 INT-slice builder, PR #1413; measured on main `5caea2a5`) | refuses (`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`) in both modes | stores 42 in both modes |
| The JSON reader, PERMISSIVE, DOUBLE or FLOAT from a JSON string value `'1.0'`, `'1e3'` or `'nan'` | NULL for every JSON string value except `'Infinity'`, which Spark returns as inf | parses them: 1.0, 1000.0 and NaN |
| The CSV reader, explicit schema, DOUBLE, from `'nan'` | NULL | NaN |

Not counted as silent cells: the TIMESTAMP wrong values in the dense grid (30 per mode) came from the driver-zone rendering of a collected timestamp, not from the cast. Rendered as strings, all 34 TIMESTAMP date and timestamp cells agree in both modes (report section 0, artifact A1).

## Seats

From report section 3, with file:line on main `cb7d3943`.

- **S1, the cast kernel.** The Spark door has no STRING-to-INT, DECIMAL, BOOLEAN or DATE parse shim. Those plans keep a raw `Cast`, and `arrow::compute::cast_with_options` decides. That gives Arrow's verbatim errors and Arrow's accept set (`+1`, `01`, `-0`, `''` to a zero decimal, `'20260105'` to a date). General CAST routing is `crates/repark-functions/src/analyzer.rs:98-120`. The integer parser `string_to_integral` (`crates/repark-functions/src/cast_map/leaf.rs:294`, Spark trim and legacy fraction parse) is wired only into the map-cast UDF (`crates/repark-functions/src/cast_map.rs:273-310`). The shipped TIMESTAMP seat is `crates/repark-functions/src/spark_string_timestamp.rs:27-36`. The report sizes the seat as one analyzer rewrite that routes STRING-source `Cast` and `TryCast` to a parse function per target family, plus per-row decimal and date parsers, comparable to the TIMESTAMP seat.
- **S2, the NTZ shim.** `crates/repark-functions/src/timestamp_ntz_cast.rs:1-40` parses through Arrow's `string_to_datetime`, with no trim and no pad forms, and its Legacy and TRY path NULLs. Size (report): small; extend the pre-parse with Spark's trim and the date, year and month forms, mirroring the LTZ grammar.
- **S3, the implicit float store.** `INSERT ... SELECT s` into FLOAT or DOUBLE with ANSI off bypasses the refusal. The gate `crates/repark-iceberg/src/write/insert_gate.rs:44-81` judges only `CAST(bare column)` projections, and the matrix in `crates/repark-iceberg/src/write/store_assign.rs:27-85` (the shared `Cast.canANSIStoreAssign` translation) never sees the pair. Spark refuses in both modes. Size (report): small.
- **S4, the readers.** CSV and JSON schema application aborts the read on the first bad row instead of NULLing it under PERMISSIVE, and the whitespace-trim and FAILFAST options refuse loudly. Seat: the reader option and plumbing layer, plus the S1 kernel per row. The report gives no file:line for S4. Size (report): medium (PERMISSIVE-null plumbing per row, plus two options). The JSON DOUBLE parse and the NTZ `Z` accept show that the reader parsers are already RePark's own, so one seat covers both readers.

## What already covers or agrees

From report section 4 and section 5.

- `string-decimal-exponent-1-card-2026-11-15.md` covers the exponent-to-DECIMAL cells and nothing else in this list.
- `ansi-off-legacy-cast-1-card-2026-11-02.md` covers none of these cells: it concerns map-key array elements.
- `string-to-date-truncate-1-card-2026-10-01.md` covers none of these cells: no trailing-junk text was measured.
- `string-numeric-parse-perf-1-card-2026-10-01.md` is performance work and asserts no correctness cell.
- No card covers the DECIMAL `''` zero, the DATE `'20260105'` leniency, the TRY_CAST silent NULLs, the implicit float store, the reader PERMISSIVE, trim and FAILFAST paths, or the JSON string parsing.
- Agreeing cells that should not be re-litigated: sign and zero spellings to integers; the full FLOAT and DOUBLE CAST surface, with exponents, specials and case variants; single-letter booleans; every TIMESTAMP text, as strings; overflow texts (refuse or NULL on both engines).

## Spot-check

The orchestrator's spot-check agrees with the report on four cells: `CAST(' 1' AS INT)` (Spark 1, main refuses); `CAST('' AS DECIMAL(10,2))` (Spark NULL with ANSI off and raises with ANSI on; main `0.00` in both modes); `CAST('20260105' AS DATE)` (Spark NULL or raises; main `2026-01-05`); and a CSV read with an INT schema over the lines `1`, ` 2` and `abc` (Spark gives 1, NULL, NULL; main aborts the read). The spot-check probe is held outside the repository.

## Order

One build, shared with STRING-CAST-LENIENT-1, queued at the end of the current blocker list, after SIGNED-ZERO-UPDATE-IN-LIST-1. The build is not dispatched.

## Append (2026-11-16): ruling A1, the ANSI-on split

The owner, 2026-11-16, about 23:40 UTC, verbatim "Merge those and defaults.", ruled A1: the scoped label ICE-V2-FLAT-AWS-LABEL-1 is scoped to ANSI on, which is Spark 4's default. A defect seen only with ANSI off no longer blocks the label. The record is [rulings-2026-11-16.md](../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-16.md), section A1. The table above is unchanged. Each cell's mode below is read from the card's own rows and text.

**Still block (silent with ANSI on):**

- `CAST('' AS DECIMAL(10,2))` and `TRY_CAST` of the same text: main `0.00` in both modes.
- `CAST('20260105' AS DATE)` and `TRY_CAST` of the same text: main `2026-01-05` in both modes.
- `TRY_CAST` of a whitespace text to TINYINT, SMALLINT, INT or BIGINT: main NULL in both modes.
- `TRY_CAST` of a whitespace text to FLOAT or DOUBLE: main NULL in both modes.

**No longer block (ANSI off only):**

- `TRY_CAST` of a padded DATE text: the row states ANSI off.
- `CAST` of a padded TIMESTAMP_NTZ text: a silent NULL with ANSI off; the card says "With ANSI on, main refuses instead", and that is the CAST answer.
- `INSERT ... SELECT s` of a text into FLOAT or DOUBLE: the row states ANSI off. The table gives no ANSI-on cell for main on this row.

**Mode not stated:**

- `TRY_CAST` of a padded TIMESTAMP_NTZ text: the card does not give its ANSI-on answer, and TRY_CAST does not refuse. Its half of the row is not shown to be ANSI off only.
- The JSON reader, PERMISSIVE, DOUBLE or FLOAT from a JSON string value: the card states no mode.
- The CSV reader, explicit schema, DOUBLE from `'nan'`: the card states no mode.

A cell whose mode is not stated is not shown to be ANSI off only, so it stays in the blocking half until its mode is measured. This reading of A1 is the clerk's, for the owner to confirm. The card's status and severity lines are unchanged by this append.

## The store slice (2026-12-01)

The owner, 2026-12-01, about 20:40Z, Q9, verbatim:

> Then a store slice of STRING-CAST-SILENT-1, grid first: INSERT ... SELECT
> of a text column into FLOAT or DOUBLE refuses as Spark does. Main stores
> it in both ANSI modes today. When it merges, the card stops blocking and
> its cast rows are named not covered.

So when this slice merges, the card stops blocking the scoped label ICE-V2-FLAT-AWS-LABEL-1, and its cast rows (the
`CAST`/`TRY_CAST` rows of "Silent cells", seats S1 and S2, and the reader rows of S4) are named not covered in the
label text.

The owner, 2026-12-02, about 01:40Z, Q3 (the rating and the label's input, verbatim):

> - Rating: STRING-CAST-SILENT-1 keeps S1 and stops blocking when #1468
>   merges. The label names the input: INSERT ... SELECT into FLOAT or DOUBLE
>   of a text expression other than a column, a literal, CAST to STRING, ||
>   or a listed function is stored where Spark refuses, in both ANSI modes.
> - A follow-up slice, not label-blocking, after the blockers have seats:
>   CASE, coalesce, nvl, IF, min, max, window and scalar-subquery sources
>   whose every branch is text refuse. If it merges before v1.5.8 is cut,
>   the label's wording shrinks to what is left. Evidence: [task/wo/string-cast-silent-1/](../../wo/string-cast-silent-1/evidence/counts.json)
(`evidence/counts.json`, `evidence/mutants.json`, `evidence/pins/`, `evidence/record_pins.py`).

- **Cause, measured.** The analyzer gate `InsertStoreAssignment` already refuses `STRING` into `FLOAT`/`DOUBLE`
  through the shared matrix (a Rust probe on a bare session refuses it). On the Spark door it never sees the pair:
  the pre-coercion rule `spark_float_stringify` turns the insert's conform `CAST(s AS DOUBLE)` into
  `__repark_parse_java_double__(s)` (or folds an aliased text literal) before the gate runs, so the store parses
  the text with Java's rules. `INT`, `BIGINT`, `DECIMAL`, `BOOLEAN` and `DATE` targets refuse because
  `spark_string_integral_cast` holds the insert projection; `spark_float_stringify` does not. The overwrite doors,
  `BY NAME`, `MERGE` and `UPDATE` judge the planned source type at their own seats and already refused.
- **The seat.** `crates/repark-iceberg/src/write/insert_gate.rs::InsertTextStore`, seated by
  `crates/repark-spark/src/extension.rs::configure_analyzer_rules` before `spark_timestamp_unit_widen`, ahead of
  the door's pre-coercion rewrites. For each `CAST(column AS FLOAT|DOUBLE)` of the insert projection it calls the
  same matrix (`refuse_unless_write_store_assignable`) when the source is text and Spark also types it `STRING`:
  a text table column, a text literal, `CAST(… AS STRING)`, `||`, or a listed string function (`concat`,
  `substr`, `upper`, `trim`, …), through projections, aliases, filters, sorts, limits, joins, `GROUP BY` keys,
  views (the session's definition plans) and `UNION` arms that are all text without a cast. This keeps
  STORE-TS-TO-NUMERIC-1's narrowing rule (its ledger's C-007): a new refusal trusts RePark's planned type only
  where it equals Spark's. 239 added product lines (band 300).
- **The grid on the head** (the verifier's 3,680 cells, both ANSI modes, New York and UTC; `score.sh`):
  - 850 moved onto Spark, 0 moved off; no cell's stored rows changed; every changed cell is in the slice's scope.
  - By door, ANSI on / off: `INSERT INTO … SELECT` 190 / 238, `insertInto` 54 / 94, `writeTo().append()` 30 / 68,
    `saveAsTable` append 24 / 34, partial column list 24 / 32, reordered list 24 / 32, full list 0 / 6.
  - `slice` cells still off Spark: 0 (main 750). `slice` cells both refuse with another class: 0 (main 326, the
    ANSI-on run-time `CAST_INVALID_INPUT` on `'abc'`; the NOT NULL cells' Arrow error).
  - `slice-boundary`: the text-literal half (100 cells, `SELECT 2 AS id, '2.5' AS d`) moved onto Spark; the inline
    `VALUES` half (108 cells) stays as main (see the card lines).
  - Classes per mode, head (main): ANSI on EQUAL 126 (126), BOTH-REFUSED 1,614 (1,268), ACCEPTED-WHERE-SPARK-REFUSED
    100 (446); ANSI off EQUAL 198 (198), BOTH-REFUSED 1,492 (988), ACCEPTED 120 (624), REFUSED-WHERE-SPARK-ANSWERS
    30 (30).
- **The insert corpora** of STORE-STRING-ASSIGN-1 (2,116 cells): 0 moved, 0 lost refusals, 0 new false refusals,
  0 false acceptances.
- **The Spark-door scoreboard** (all 51 lanes, release-fast packages): main and the head 9,238 EQUAL of 16,645;
  0 moved on, 0 moved off, 0 changed while still unlike.
- **Cost** (the grid README's three shapes on `(id INT, d DOUBLE)` hadoop-catalog v2 tables; one exclusive measure
  hold, six alternating runs per side, a fresh table per run; release-fast packages). Head over main, medians:
  C1 (`INSERT INTO t SELECT id, d` of 10M `DOUBLE` rows) 0.962; C2 (10M `INT` rows into `DOUBLE`) 1.004; C3
  (`MERGE` of 1M rows into 1M, half matching) 0.933. Worst 1.004 against the 1.15 bar. The gate adds one walk of
  the insert projection at analysis; no plan changes for a non-text source.
- **The facade** on the head (`--timeout=900`): 50,025 cases, the 4 allow-listed failures only (no new failure;
  the 72 new pin cases pass).
- **Card lines (not built here).**
  - An inline `VALUES` table inside a `SELECT` (`INSERT INTO t SELECT * FROM VALUES (1, '2.5') AS v(id, d)`,
    108 grid cells): DataFusion types the `VALUES` cells against the target's columns inside the `VALUES` node, so
    the insert projection holds no store cast, and an explicit `CAST('2.5' AS DOUBLE)` cell plans the same as the
    text. Refusing at that plan would refuse a cell Spark stores. Its seat is the `VALUES` gate
    (`void_type/select_values_arms.rs`, STORE-STRING-ASSIGN-1, PR #1458), which reads the SQL text.
  - `INSERT … VALUES` of a text into `FLOAT`/`DOUBLE` (108 grid cells): PR #1458, unchanged here.
  - A text expression the gate does not judge keeps main's store: `CASE`, `coalesce`, `nvl`, `IF`, `min`, `max`,
    a window function, a scalar subquery, a function outside the list (`format_string`, `date_format`,
    `get_json_object`, `format_number`, …), an element (`split(…)[0]`, `array(…)[0]`, `element_at`, `m['k']`) or a
    struct field, and a cast inside a `UNION` arm. Spark widens such a source to `DOUBLE` and stores it only when a
    branch is a number and ANSI is on (pinned in `test_store_ts_to_numeric_1.py`, unchanged). When every branch is
    text, Spark types it `STRING` and refuses in both ANSI modes, and the head stores it, as main does. Measured by
    the verifier on Fable's 33 text sources (both modes, New York and UTC, read back on Spark): with ANSI on, 15
    sources store where Spark refuses (all-text `coalesce`, `nvl`, `CASE` (two forms), `IF`, `max`, `min`,
    `first_value … OVER`, a scalar subquery, `format_string`, `date_format`, `get_json_object`, `split(…)[0]`,
    `array(…)[0]`, a struct field); with ANSI off, the same 15 plus the three text-and-number mixes. In each, the
    head stores the same rows as main. The unseen set's 14 cells off Spark (7 sources) are of this kind, as is the
    verifier's own attack outside the list (`greatest`, `least`, `nullif`, `lag`, `ROLLUP`, `regexp_extract`, a CSV
    read without `inferSchema`). One Rust pin, `a_source_spark_types_other_than_text_still_stores`, lists
    `max(v) … GROUP BY k` over a text `v`: it asserts this card line's store and flips when the follow-up slice
    lands.
  - With ANSI on, an explicit `CAST('' AS DOUBLE)` or `CAST('' AS FLOAT)` stores NULL where Spark raises
    `CAST_INVALID_INPUT` (4 grid `control` cells): the cast kernel, seat S1.
  - With ANSI off, an explicit `CAST` of a junk text to `DECIMAL`, `DATE` or `BOOLEAN` refuses with Arrow's cast
    error where Spark answers NULL (30 grid cells): seat S1 and STRING-CAST-LENIENT-1.
  - A NULL into a `NOT NULL` column through an explicit `CAST` names Arrow's "declared as non-nullable" error
    where Spark names `NOT_NULL_ASSERT_VIOLATION`; both refuse.
- **Pins.** `python/repark/tests/writes/test_string_cast_silent_1_store.py`: 72 cases, each measured on Spark
  4.1.2 (`evidence/pins/spark.json`): every append door (`INSERT INTO … SELECT`, `insertInto`,
  `writeTo().append()`, `saveAsTable` append) refuses a text column and a `concat` expression into `FLOAT` and
  `DOUBLE`, both ANSI modes, and writes nothing; a text literal refuses; an explicit `CAST` to either float type
  stores on every door; `INSERT OVERWRITE` keeps refusing. 36 red on main `cb4a87839`, 72 green on the head.
  Rust: four tests in `insert_gate.rs` (`a_text_source_into_float_or_double_refuses_as_spark_does`,
  `a_source_spark_types_other_than_text_still_stores`, `text_into_other_targets_is_left_to_the_store_assignment_gate`,
  `the_text_store_gate_seats_before_its_anchor_or_refuses_without_it`). Three mutants (`evidence/mutants.json`): the gate back to a
  bare text column only, `FLOAT` left out, and the explicit-`CAST` exemption removed; each turns a Rust pin red.

## The all-text slice (2026-12-02)

The owner, 2026-12-02, about 01:40Z, Q3 (the follow-up, verbatim):

> - A follow-up slice, not label-blocking, after the blockers have seats:
>   CASE, coalesce, nvl, IF, min, max, window and scalar-subquery sources
>   whose every branch is text refuse. If it merges before v1.5.8 is cut,
>   the label's wording shrinks to what is left.

Built on branch `fix/string-cast-silent-1-all-text` (S1, not label-blocking). Evidence beside the store slice's:
`evidence/counts.json` (`all_text`), `evidence/mutants.json` (M4 to M7), `evidence/pins_all_text/`,
`evidence/record_pins_all_text.py`.

- **The rule.** `InsertTextStore` (`crates/repark-iceberg/src/write/insert_gate.rs`) now also judges a source whose
  every branch is a proven text (the store slice's leaves) or a bare `NULL`, with at least one text: `CASE`,
  `coalesce`, `nvl`, `ifnull`, `nvl2`, `IF`, `min` and `max`, a value window (`first_value`, `last_value`,
  `nth_value`, `lag`, `lead`, `min` or `max … OVER`) and a scalar subquery, through any nesting, view, CTE, join,
  `DISTINCT` or `UNION ALL` arm. Spark types it `STRING` and refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`
  in both ANSI modes; the head refuses through the same matrix call. A number branch is not text, so the ANSI-on
  widening to `DOUBLE` is unchanged. Each branch must also plan as text, and the walk runs before type coercion.
- **A DataFrame source arrives analyzed.** The DataFrame doors register the frame as a view whose plan is already
  coerced, so `CASE WHEN … THEN 1.0 ELSE s END` reaches the gate as a cast of `1.0` to text. A first build trusted
  that cast and refused 8 frame-probe cells Spark stores (`CASE … 1.0 …` from a frame, ANSI on); under a
  `SubqueryAlias` or a view a cast branch is now not trusted. 120 added product lines.
- **The grid on the head** (4,908 cells, four sessions, against main `50739c607`): 2,392 moved onto Spark, 0 off,
  0 other class changes, 0 stored rows changed. Onto by door, ANSI on / off: `INSERT INTO … SELECT` 912 / 1,264,
  `insertInto` 28 / 44, `writeTo().append()` 28 / 44, `saveAsTable` append 28 / 44. `slice` cells still unlike Spark:
  0 (main 996 on, 1,396 off); `slice` cells refused with another class: 0 (main 508 on, 108 off). Main `50739c607`
  scores the grid as `f2b95813f` did: 0 moved.
- **Unchanged here:** #1468's grid (3,680 cells) 0 moved; STORE-STRING-ASSIGN-1's insert corpora (2,116 cells)
  0 moved; the Spark-door scoreboard (all 51 lanes) 9,238 EQUAL of 16,645 on both, 0 on, 0 off. A frame probe
  (244 cells: frames made and written under either ANSI mode, temporary views, CTEs, subqueries, DataFrame-API
  sources): 90 onto, 0 off.
- **Cost** (the grid README's K1 to K3, one exclusive hold, six alternating runs per side, a fresh warehouse per run,
  release-fast packages), head median over main: K1 0.955, K2 1.050, K3 0.940; bar 1.15. The fresh verifier, under
  its own hold: K1 1.013, K2 1.024, K3 1.075. The spread is noise, and both sets are under the bar.
- **Card lines: still unlike Spark on the head, as on main.**
  - With ANSI off, a source mixing text and a number branch is `STRING` to Spark and refuses; the head stores it
    (92 grid cells: `CASE`, `coalesce`, `IF`, `nvl`, `ifnull`, `nvl2` with a number branch, a number `UNION ALL` arm).
  - With ANSI on, an integral branch (`nvl(s, 0)`, `ifnull(s, 0)`) widens to `BIGINT` on Spark and `'2.5'` raises
    `CAST_INVALID_INPUT`; the head stores 2.5 (8 cells). A decimal branch (`coalesce(s, 1.0)`) widens to `DOUBLE` on
    Spark; the head types `DECIMAL` and refuses with Arrow's error (8 cells).
  - A function outside the list, an element or a struct field (`format_string`, `date_format`, `get_json_object`,
    `split(…)[0]`, `array(…)[0]`, `element_at`, a map value, `regexp_extract`, `greatest`, `nullif`,
    `format_number`): 12 cells on, 44 off.
  - A cast branch (`coalesce(s, CAST(id AS STRING))`) inside a derived table, CTE, view or DataFrame source, a cast
    inside a `UNION` arm, and `lag`/`lead` with a default that is not text keep main's store where Spark refuses.
  - The grid README's control lines (`s + 0` and `CAST(coalesce(s, '0') AS DOUBLE)` with ANSI off, `UPDATE … SET d =
    (SELECT …)`, `try_cast(' 1' AS DOUBLE)`) are unchanged.
  - Found by the fresh verifier, head = main:
    - A text column grouped under `ROLLUP`, `CUBE` or `GROUPING SETS` (`SELECT k, s … GROUP BY ROLLUP(k, s)`) stores
      where Spark refuses. This is older than the slice.
    - `try_cast(x AS STRING)` as a branch is a function outside the list.
    - With ANSI on, a mixed DataFrame source refuses where Spark stores: `max(coalesce(s, x))` from `groupBy().agg`
      or a `Window`, and `F.coalesce('s', 'x')`, including one built under ANSI off and written under ANSI on.
      This is older than the slice.
- **The label line that shrinks** (the text lives in draft #1470): INSERT ... SELECT into FLOAT or DOUBLE of a text
  expression is stored where Spark refuses, in both ANSI modes, when it is not built only from a text column, a
  literal, CAST to STRING, `||`, a listed function and the all-text branching forms over them (CASE, coalesce, nvl,
  ifnull, nvl2, IF, min, max, a value window, a scalar subquery). It is also stored when a CAST to STRING branch sits
  inside a derived table, CTE, view, DataFrame source or UNION arm, and when a text column is grouped under ROLLUP,
  CUBE or GROUPING SETS. With ANSI off this includes a branching source that mixes text with a number.
- **Pins.** `python/repark/tests/writes/test_string_cast_silent_1_all_text.py`: 190 cases, each a Spark 4.1.2 cell
  (`evidence/pins_all_text/spark.json`): 13 slice sources refuse into `DOUBLE` on each append door and into `FLOAT`,
  12 nesting forms refuse, 4 number-branch sources store on every door with ANSI on, an all-`NULL` `CASE` stores
  NULL, 6 sources store into a `STRING` column; 154 red on main, 190 green on the head. Rust, in `insert_gate.rs`:
  `an_all_text_branching_source_refuses_through_any_nesting`,
  `a_branch_that_is_a_number_or_every_branch_null_still_stores` and
  `an_analyzed_frame_keeps_a_coerced_number_branch_and_its_text_literals`; the `max(v) … GROUP BY k` line of
  `a_source_spark_types_other_than_text_still_stores` moved to the first, as the store slice's card line said.
  Four mutants (M4 to M7), each turning a Rust pin red: the all-text test dropped, the walk stopping at one nesting
  level, the gate refusing a mixed source, and a cast branch trusted under an alias.

- **The fresh verifier (2026-12-02, Opus 5.5 high): PASS, 0 class (a).** Grid 2,392 onto, 0 off; the 408-cell
  unseen set 260 onto, 0 off; its own attack (878 cells, a parquet target among them) 288 onto, 0 off, no false
  refusal; #1468's grid, the insert corpora and the scoreboard 0 off; the facade the 4 allow-listed failures; 190
  pins green on the head (154 red on main); M4 to M7 killed. Its three record nits are fixed above: the label line
  names the cast-branch and grouping-set stores, the grouping-set and DataFrame lines are carded, and its cost is
  recorded. The 120 added product lines are right (the check's brief said 121).

Up: [map.md](map.md).
