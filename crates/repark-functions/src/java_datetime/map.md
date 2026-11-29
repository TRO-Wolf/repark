# map — repark-functions/src/java_datetime

## Purpose

Children of [`../java_datetime.rs`](../java_datetime.rs), the shared Java-pattern parser, split
out because the parent sits at its 1000-line ceiling.

## Contents

- `walk.rs` — **DATETIME-PATTERN-PARSE-1 (2026-11-28):** the token walk behind
  `parse_wall_text`, every `to_timestamp` / `to_date` / `unix_timestamp` / `to_unix_timestamp` /
  `to_timestamp_ltz` / `to_timestamp_ntz` / `try_to_timestamp` / `try_to_date` parse with a
  format. **Delta 1:** the `from_csv` `timestampFormat` / `dateFormat` options compile through
  the parent's `compile_exact_java_pattern` (`exact_pattern`): main's fixed-width parse, literal
  brackets and no refusal, in every session (`from_json` and the readers refuse those options).
  - An `S` run of width *n* takes 1 to *n* digits, as Spark's
    `appendFraction(NANO_OF_SECOND, 1, n, false)` does; the nanos scale by the digits taken.
    No digit, or more than *n*, fails at the same index main reported.
  - **Delta 1:** except a run of width 2 or more reached, with no literal between, through
    digit fields from a field Spark reads without a width bound (`yyyy`, `y`, `yyy`, or a
    one-letter `M d H h m s`). Java's adjacent value parsing reserves digits only for the
    chain's fixed-width fields (a width-1 `S` among them), so the greedy field takes the run's
    digits and Spark refuses every text (`yyyyMMddHHmmssSSS`, `yyyyMMddSSS`). `starve_fractions`
    makes that run `JavaToken::Unsupported`: every text fails at the run, NULL with ANSI off,
    `[CANNOT_PARSE_TIMESTAMP]` with ANSI on, NULL from `try_to_date`. A chain led by a bounded
    field (`yy`, `HH`, `MM` …) parses as before.
  - `[` opens and `]` closes an optional section (`link` pairs them; `JavaToken::Open` holds
    the index after its `]`). Sections nest; an unclosed `[` runs to the pattern end; a `[`
    inside quotes stays a literal; an empty `[]` is a no-op. A stray `]` refuses with
    `[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION]`, `try_` forms
    included, on the first non-NULL row (`ParsedPattern::refusal`, raised by
    `parse_wall_or_null`): Spark builds the formatter only for a non-NULL input, so a NULL row
    or an all-NULL column answers NULL. The CSV options read a stray `]` as a literal, as main
    does. `walk` saves the cursor at each `[`, commits it at `]`, and on a position
    failure inside a section restores it and resumes after the section, as Java's optional
    `CompositePrinterParser` does; a committed section is never re-entered. A field-range
    failure (`Invalid value for …`) is not rolled back.
  - Inside a section, a field that sets a value already parsed with a different value fails
    the section, as Java's `setParsedField` conflict does. Outside sections the later value
    still wins, as on main.
  - Two shapes keep main's literal brackets and exact-width fractions (`ParsedPattern::exact`):
    a pattern with a token this parser cannot read (`JavaToken::Unsupported`, the zone letters
    among them), and a pattern whose digit run crosses a section boundary after a field Spark
    reads without a width bound (`yyyy`, or a one-letter `M d H h m s`). Java's adjacent value
    parsing does not reach into a section, so Spark's greedy field there takes the section's
    digits and fails a text this walk would accept.
  - **Delta 1:** an unterminated quote refuses with Spark's
    `[INVALID_DATETIME_PATTERN.WITH_SUGGESTION] Unrecognized datetime pattern: '<pattern>'` text
    (the pattern quoted and escaped as Spark prints it), raised by the parent's `java_tokens`.
  - `try_dates_with_format` is `try_to_date`'s two-argument arm: `to_date_with_format` with ANSI
    off, so a time-bearing pattern parses its time and returns the date, a year-less pattern
    defaults to 1970, and a pattern error still raises. An all-NULL input answers NULL without
    compiling the pattern, as Spark does.
  - Pins: `java_datetime::walk::tests::*`, `try_invert::convert::tests::try_to_date_parses_time_bearing_and_year_less_patterns`,
    and [test_datetime_pattern_parse_1.py](../../../../python/repark/tests/timestamps/test_datetime_pattern_parse_1.py)
    (Spark 4.1.2 oracle beside it). Card:
    [datetime-pattern-parse-1-card-2026-11-28.md](../../../../task/roadmap/mid-term/datetime-pattern-parse-1-card-2026-11-28.md);
    NTZ-session cells are excepted by family there.
