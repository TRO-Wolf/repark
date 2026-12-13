# Contract: repark-fn-numeric

## The one job

The declarations of Spark's numeric, bitwise, random, conditional and null-handling functions: for each, its identity, the argument types it takes, the
conversions Spark applies, the result type and nullability, its determinism, and whether it can fail, as
data in the shape `repark-function-api` defines. The analyzer binds a call from these today; the kernels
that run each function join their declaration here in stage S4, and until then this crate evaluates nothing.

## What must always hold

1. Every declaration is measured: its cells are recorded from Spark 4.1.2 and a test compares the
   declaration with them, in ANSI mode and in legacy mode. A function without cells is not declared.
2. A function is declared once, in one family crate; its aliases are names of that one declaration.
3. A type rule is data wherever Spark's rule is regular, and a named pure function over types where it is
   not; it is total: every combination of argument types gives a result or Spark's error condition.
4. Every function is declared able to fail in both modes, not foldable and not null-intolerant, until the
   optimizer and the kernels exist (owner, 2026-12-08). The measured candidates are kept as records in
   `crates/repark-testkit/tests/fixtures/families/cannot-fail.md` and `properties.tsv`; they are not in force.
5. No evaluation, no batches, no session state, no setting read, and never a DataFusion or Arrow type.
6. No input can crash a rule: a deep type or a long argument list is refused with a `repark_error::Error`.

## What it may depend on

`repark-function-api`, `repark-types`, `repark-error`.

## Exit tests

- FN1: the crate's declared functions equal Spark on their recorded cells; every name of Spark's registry
  that belongs to this family is either declared or listed as not yet declared, and none is in two families.

## Open cards

The function families' cards are listed once, in
[the test kit's contract](../repark-testkit/CONTRACT.md#open-cards-of-the-function-families).

## Per-file rules

What each source file declares, case by case, measured on Spark 4.1.2 (unit FL1, 2026-12-11). A unit that changes what a file declares changes its row here; the map row says only what the file is.

| File | Rules |
|---|---|
| `src/values.rs` | `family_entries` declares FL1's numeric functions. `bitmap_bucket_number` and `bitmap_bit_position` take BIGINT with an implicit cast from INT, DECIMAL, DOUBLE, STRING and NULL, refuse a DATE with `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` (requiredType "BIGINT") and return BIGINT, nullable as the argument; no position is refused. `bitmap_count` takes BINARY exactly (`Arguments::Each { site: None }`: no implicit cast, and a NULL literal is refused with inputType "VOID", requiredType "BINARY") and returns BIGINT, nullable as the argument. `equal_null` and `nanvl` have their rules in `compare.rs`. `nullif` and `nullifzero` are not declared (card FL1-C10 of the dialect's contract). Since unit SK1 it also declares the six scalar sketch functions under Spark's expected input types (no implicit cast for a typed argument; an untyped NULL retyped), each nullable when an argument is: `theta_sketch_estimate` and `hll_sketch_estimate` take BINARY and give BIGINT; `theta_intersection` and `theta_difference` take two BINARY and give BINARY; `theta_union` takes two BINARY and an INT (default 12) and `hll_union` two BINARY and a BOOLEAN (default false), both giving BINARY. A third argument that is a column, or out of range, binds: Spark checks it only at run time (card SK1-C1). |
| `src/compare.rs` | `equal_null(a, b)` is BOOLEAN, never null. Each argument carries the casts of the null-safe comparison Spark evaluates for it, `a <=> b`, in each ANSI mode: the dialect's chained casts give each argument its first cast, and the rule converts an argument still unlike the comparison type to it, a NULL by retyping it. Over an ARRAY, a MAP or a STRUCT on either side, the other not NULL-typed, it binds only two types equal apart from nullability and keeps both as written; any other such pair falls back as `equal_null over two types the lookup cannot compare` (Spark casts some of these pairs and refuses others: card FL1-C11). A pair with no comparison type falls back by that name too, a map or a variant inside as `an equality over a map or a variant inside equal_null`, and a number against a DATE is refused `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` with Spark's `sqlExpr` (`(i <=> dt)`). `nanvl(a, b)` is FLOAT when both arguments are FLOAT (or one is FLOAT and the other NULL), else both are cast to DOUBLE; a NULL-typed argument is cast first to the other argument's type and then to DOUBLE or FLOAT, as Spark casts it; it is nullable when an argument is. |
| `src/sketch.rs` | Unit SK2. `kll_sketch_get_n_<t>`, `kll_sketch_to_string_<t>` and `kll_sketch_merge_<t>` take BINARY with implicit casts and are nullable as their arguments. `kll_sketch_get_quantile_<t>` and `kll_sketch_get_rank_<t>` apply the implicit casts (array elements included) before they check that the second argument is foldable; a non-foldable one is `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` (`inputName` `quantile` or `rank`, the cast type as `inputType`), checked before the first argument's type; the range 0 to 1 is Spark's run-time check; the result is a scalar or an ARRAY whose elements are never null, nullable as the arguments. |
