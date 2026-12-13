# map — repark-functions/src/csv

## Purpose

FNP-GEN-1 `from_csv` / `schema_of_csv` support. The scalar kernels parse one CSV
record per row; the `fold` analyzer rule validates the options literal and folds a
`schema_of_csv` schema argument into a DDL literal before `TypeCoercion` runs.

## Contents

- `from_csv.rs` — the `from_csv` scalar UDF plus its `#[cfg(test)]` pins (PERMISSIVE
  partial rows, FAILFAST, the corrupt-record column, the quoted separator, a sliced
  input, NULL documents). Argument checks live in `return_field_from_args` so both
  doors raise the same condition: arity `[WRONG_NUM_ARGS]`, non-string input
  `[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]`, non-literal schema
  `[INVALID_SCHEMA.NON_STRING_LITERAL]`, bad DDL `[PARSE_SYNTAX_ERROR]`, complex
  field `[UNSUPPORTED_DATATYPE]`, non-string option `[INVALID_OPTIONS.NON_STRING_TYPE]`,
  non-map options `[INVALID_OPTIONS.NON_MAP_FUNCTION]`; the struct answers NULL for
  a NULL document and carries the input nullability.
- `field.rs` — **CSV-FIELD-KERNEL-1 (2026-11-20):** Spark 4.1.2's CSV field converters
  (`UnivocityParser.makeConverter`) as one Rust kernel, the single converter home `from_csv` can
  call later (re-seating it is an S2 card). Per-token converters: `java_long` / `java_integral`
  (Java's radix-10 parse, ASCII digits); `csv_float` / `csv_double` (the `NaN`, `Inf`, `-Inf`
  tokens, then Java's `parseFloat` / `parseDouble` grammar: Java's trim of code points up to
  U+0020, `NaN` and `Infinity` with a sign, one `fFdD` suffix, hex floats rounded to nearest even;
  never `str::parse` alone); `csv_boolean` (`equalsIgnoreCase`, so `falſe` is `false`);
  `csv_decimal` (`new BigDecimal(text.replaceAll(",", ""))`, HALF_UP to the scale, NULL on a
  precision overflow, an exponent answered without work proportional to it); `csv_date`
  (`stringToDate`, years of four to seven digits, then the `GMT`-stripped retry;
  `spark_string_to_date` is `pub(crate)` and reused by `datetime::spark_date_part` for Spark
  `STRING` → `DATE` coercion); `csv_timestamp`
  (`stringToTimestamp` in the session zone, the same retry); `csv_timestamp_ntz`
  (`parseWithoutTimeZone`: a zone or a time alone is a misfit, and no zone is ever read). The
  array kernel `csv_field_array` answers NULL for a NULL text and for a misfit, and
  `misfit_rows` reports the misfits apart from NULL input. `__repark_csv_field__` (its second
  argument, a string literal, is the Arrow type's name: a typed NULL would meet the integer
  literal narrowing) registers through `functions()`; `csv_field_expr` builds it. `nullValue` stays outside the kernel. Intervals, `VARIANT` and every type without a
  converter refuse by name at plan time (`check_csv_field_target`). Unicode digits are a declared
  divergence (Spark parses them for the integers and `DECIMAL`). Nothing reads through it yet.
  Tests: [field/map.md](field/map.md).
- `fold.rs` — the `CsvFold` analyzer rule, registered before `TypeCoercion` so a
  `map('sep', 1)`-style literal still carries its declared types. It refuses a
  `DROPMALFORMED` mode on a readable literal options map with
  `[PARSE_MODE_UNSUPPORTED]`; every other check is type-based in the kernels.
- `fold.rs` — **Step 4b (run 18a):** the rule also folds a literal
  `schema_of_csv` call into its DDL string, aliased `schema_of_csv(<csv text>)`.
  It peels the `__repark_spark_nonnull__` shim `SparkNullability` wraps around a
  `map`/`make_array` options call, folds through the name-preserving outer alias
  that shim leaves behind, and reads the options map in its pre-coercion
  (`map(k, v, …)`) or post-coercion (`map(make_array, make_array)`) shape. A
  `from_csv` schema that is still not a literal after the fold raises
  `[INVALID_SCHEMA.NON_STRING_LITERAL]` here, so the kernel answers a `Null`
  placeholder meanwhile and the rebuilt `Projection` (also `Aggregate`/`Window`)
  carries the struct type. Non-foldable input raises
  `[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT]`, a NULL literal
  `[DATATYPE_MISMATCH.UNEXPECTED_NULL]`, a non-string literal
  `[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]`, and an empty document the
  `[INTERNAL_ERROR]` defect.
- `from_csv.rs` — **Step 7 (run 18a):** gate pass only — the token arms parse
  straight into their target width and the null-mark shares one helper; answers
  are unchanged.
- `from_csv.rs` — **Remediation (run 18a):** tokens map onto the data fields only
  (the corrupt-record column takes no token slot); a row is malformed when the
  token count differs from the data-field count or a field conversion fails, and
  the whole record lands in the corrupt column wherever that column sits.
  `return_field_from_args` refuses a non-STRING corrupt column with
  `[INVALID_CORRUPT_RECORD_TYPE]` at analysis on both doors.
  pins: fnp-gen-1/L-001, R-18a-13
- `from_csv.rs` / `csv.rs` — **Remediation (run 18a):** `invoke_with_args` reads
  the schema and options off the `ColumnarValue::Scalar` (a 0-length schema array
  answers an empty `Null` frame instead of indexing row 0) and only the document
  column goes through `values_to_arrays`; naive `TIMESTAMP` values localize in
  the session zone while `TIMESTAMP_NTZ` stays wall-clock, and `TIMESTAMP`
  builders carry the field's zone. Default stamps try the offset then the naive
  then the date-only chrono shapes shared with `from_json`; `dateFormat` /
  `timestampFormat` compile once per invoke through the shared Java pattern
  machinery (`CsvStampParsers`), never fall back to `dateFormat` for a
  `TIMESTAMP` field, and fall back to the legacy parser only when the pattern
  itself does not compile. **DATETIME-PATTERN-PARSE-1 delta 1:** `stamp_parsers` compiles
  through `java_datetime::compile_exact_java_pattern`, so the options keep main's fixed-width
  parse with literal brackets in every session.
  pins: fnp-gen-1/L-002, L-003, L-004, PERF-001, PERF-002, PERF-006
- `from_csv.rs` / `schema_of_csv.rs` — **Remediation (run 18a):** `DECIMAL`
  tokens run through `from_json`'s `decimal_units` scaler (HALF_UP, scientific
  notation, precision overflow to NULL); the inference ladder gains fractional
  and `Z` stamps, `yyyy-MM-dd HH:mm`, `DECIMAL(n,0)` past `BIGINT` (capped at
  precision 38) and a `1.5f`-style float suffix to `DOUBLE`, sharing the default
  stamp shapes with the parser (date-only stays `DATE`).
  pins: fnp-gen-1/L-005, R-18a-14
- `csv.rs` / `from_csv.rs` — **Remediation (run 18a):** the tokenizer borrows
  unquoted fields (`Cow`, allocating only for quoted/escaped ones) and the
  FAILFAST payload rebuilds on scratch builders for the single malformed row, so
  the PERMISSIVE path carries no payload copy; answers are unchanged.
  pins: fnp-gen-1/PERF-004, PERF-005
- `schema_of_csv.rs` — the `schema_of_csv` scalar UDF plus its `#[cfg(test)]`
  pins (the Spark `CSVInferSchema` ladder and renderer, the quoted separator, the
  `sep` option, the empty-document `INTERNAL_ERROR` defect, NULL, non-string
  input, non-map options). The kernel answers one DDL string per row and lets a
  `Null`-typed first argument through so the fold rule raises
  `[DATATYPE_MISMATCH.UNEXPECTED_NULL]`; the fold rule (step 4b) folds a literal
  call at analysis time.

## Pointers

- Up: [../map.md](../map.md)
