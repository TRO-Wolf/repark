# Contract: repark-fn-datetime

## The one job

The declarations of Spark's date, timestamp, time and interval functions: for each, its identity, the argument types it takes, the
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

What a source file declares, where a unit measured it on Spark 4.1.2. A unit that changes what a file declares changes its row here; the map row says only what the file is.

| File | Rules |
|---|---|
| `src/part.rs` | Unit DTX1. `date_part`, `datepart` and `extract` take Spark 4.1.2's 38 field names for its 12 parts, matched after upper-casing as Java's `Locale.ROOT` does. A NULL field folds only over NULL, STRING, CHAR and VARCHAR. An unknown field falls back as `an invalid extract field`, a date field of a `TIME` as `an extract field of a TIME without cells`, an interval field the interval does not hold as `an extract field the interval does not hold`, and a foldable field that is not a literal as `a field that is foldable but not a literal`. Cells: `dtx1.rows.tsv`. |
| `src/rules.rs` | Unit DTT1. `made` sends a call of two or three arguments to `made_from_date_time`: the DATE-and-`TIME` forms of `make_timestamp`, `try_make_timestamp`, `make_timestamp_ltz` and `try_make_timestamp_ltz` give `TIMESTAMP`, nullable when an argument is, whatever `spark.sql.timestampType` and the ANSI mode; `make_timestamp_ntz` and `try_make_timestamp_ntz` give `TIMESTAMP_NTZ`, always nullable. Arguments are DATE, `TIME(0)` to `TIME(6)` and an optional STRING zone; an untyped NULL is retyped and no other implicit cast is made; a refusal's `sqlExpr` is headed `make_timestamp` or `make_timestamp_ntz`. The six- and seven-argument forms are unchanged. Cells: `dtt1.rows.tsv`. |
