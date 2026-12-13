# Contract: repark-fn-cast

## The one job

The declarations of Spark's conversion functions and the `try_` and `to_` families that are casts by another name, and the type functions: for each, its identity, the argument types it takes, the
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

What each source file declares, case by case, measured on Spark 4.1.2. A unit that changes what a file declares changes its row here; the map row says only what the file is.

| File | Rules |
|---|---|
| `src/number.rs` | Since unit TN1, the number format of `to_number` and `try_to_number` is checked as Spark 4.1.2's `ToNumberParser` checks it, in its order: the format upper-cased by the Unicode rules Spark uses; `PR` read as angle brackets around the whole; an empty format, one without digits, a currency after a digit or a decimal point, a thousands separator at the edge of a digit group or doubled, and the sign tokens beyond one leading `S` or `MI` and one trailing `S`, `MI` or `PR` are Spark's `INVALID_FORMAT` refusals, which fall back by name because the error crate lacks the condition (card TN1-C2); more than 38 digits is checked after the format. The first argument's type is checked before the format. A non-foldable format over a collated string falls back by name (card TN1-C1): Spark's `NON_FOLDABLE_INPUT` parameters there depend on what the rule input does not carry; a collated first argument falls back by name for every format, because Spark prints the format re-collated in the output name. |
