# map — repark-functions/src/try_invert

## Purpose

FNP-7a/7b Spark `try_*` scalar kernels. Each name is the NULL-yielding inversion of a
raising path that already exists. Aggregates `try_sum` (datafusion-spark reuse) and
`try_avg` (own UDAF: decimal overflow NULL; `avg` still raises) register in
[`../aggregate.rs`](../aggregate.rs) and [`../lib.rs`](../lib.rs). `try_element_at` is an
alias of `element_at` in [`../collection.rs`](../collection.rs).

## Contents

- `mod.rs` — register the thirteen scalar kernels.
- `arith.rs` — `try_divide`, `try_mod`, `try_add`, `try_subtract`, `try_multiply`.
  Integer overflow including SMALLINT/Int16 yields NULL. Divide/mod by zero yields NULL.
  Decimal reuses `decimal_spark::try_decimal_op` (ANSI-off overflow path). Coerce/result
  types for temporal overloads live here; invoke is `temporal.rs`.
- `temporal.rs` — DATE/TIMESTAMP ± INTERVAL and INTERVAL / numeric (including `/0` → NULL).
  **TYPES-1 (2026-09-05):** the interval divisor accepts narrowed `Int32`
  (`Float64`/`Int64` before).
  DATE + HOUR/MINUTE/SECOND (nanos ≠ 0) promotes to timestamp; DATE + DAY/MONTH stays date.
  Interval-interval add/sub NULLs when the day-time duration exceeds i64 microseconds
  (Spark Duration max, 106751991 days). Interval `try_avg` is not here (FNP-11 refuse in
  [`../aggregate.rs`](../aggregate.rs)).
- `convert.rs` — `try_to_date`, `try_to_number`, `try_to_binary`, `try_to_time`.
  One-argument `try_to_date` reads its string by Spark's date rule
  (`csv/field.rs::spark_string_to_date`, DATE-STRING-PARSE-1): NULL when the text has no date
  or the day is outside chrono's range.
  Live Spark 4.1.2 `try_to_time` raises `UNSUPPORTED_TIME_TYPE`; this kernel matches that.
  `try_to_date` with a format parses through the shared Java-pattern parser with ANSI off
  (DATETIME-PATTERN-PARSE-1, [`../java_datetime/`](../java_datetime/map.md)); its own date-only
  tokenizer is gone. Pin: `tests::try_to_date_parses_time_bearing_and_year_less_patterns`.
  **FN-FIX-1:** non-foldable `try_to_number` format raises `NON_FOLDABLE_INPUT`.
  The number-format grammar and the binary decoders are `pub(crate)` for `strict.rs`.
- `strict.rs` — **FNP-11B step 5 (2026-09-15):** the raising twins `to_number` /
  `to_binary` over the shared `convert.rs` grammar (mismatch raises Spark's
  `[INVALID_FORMAT.MISMATCH_INPUT]`, malformed bytes raise `[CONVERSION_INVALID_INPUT]`;
  `to_binary` defaults to hex and also takes `utf-8` / `base64` / `binary`) and the
  `to_char` / `to_varchar` dispatcher (one kernel, two names): numerics render through an
  Oracle-style mask (`9` blanks, `0` zero-fills, `,` blanks when leading, overflow spells
  `#` with a blank group slot, the sign drops and stripped fraction digits pad — derived
  from the FNP-MATH-1 oracle cells, whose `-0.5` frame value both mask widths prove);
  timestamps and dates render through the `datetime.rs` Java-pattern path in the session
  zone; binaries render `hex` / `base64` / `utf-8`; strings pass through. Nullability is
  per input kind (timestamps answer non-nullable like `date_format`, `utf-8` binary arms
  stay nullable).
  `strict::tests::*`.
  **FNP-11B remediation round 1 (2026-09-16):** `to_char` resolves its input arm
  once (lazily, so all-null unknown inputs still answer null) with one cached
  mask and a sized builder; `to_number` / `to_binary` cache one format and
  `to_binary` sizes its builder — answers unchanged, only allocations move.

## I want to...

| ...do this | go to |
|---|---|
| change a numeric try_* | `arith.rs` |
| change DATE/TIMESTAMP ± INTERVAL or INTERVAL / numeric | `temporal.rs` |
| change a parse try_* | `convert.rs` |
| change a strict `to_*` twin or the `to_char` mask | `strict.rs` |
| change `try_element_at` | [`../collection.rs`](../collection.rs) |
| change `try_sum` / `try_avg` | [`../aggregate.rs`](../aggregate.rs) |
