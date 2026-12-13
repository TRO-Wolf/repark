# Contract: repark-fn-aggregate

## The one job

The declarations of Spark's aggregate and window functions: for each, its identity, the argument types it takes, the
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
| `src/table.rs` | `family_entries` declares the nine `regr_*` and the three `bitmap_*_agg` as Spark's analyzed plan holds them (`regr_count` stays `regr_count`, not `count`; `regr_sxx` and `regr_syy` stay themselves). `regr_count` takes a NUMERIC pair (a STRING cast to DOUBLE) and is BIGINT, never null. `regr_sxx`, `regr_syy`, `regr_sxy`, `regr_slope`, `regr_intercept` and `regr_r2` cast both arguments to DOUBLE and are DOUBLE, nullable. A DATE, BOOLEAN or BINARY argument is refused `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` (requiredType "NUMERIC" or "DOUBLE"). `bitmap_construct_agg` takes BIGINT with an implicit cast and is BINARY, never null; a position outside 0 to 32767 is Spark's run-time `INVALID_BITMAP_POSITION`, so the statement binds. `bitmap_or_agg` and `bitmap_and_agg` take BINARY exactly (`Arguments::Each { site: None }`: no implicit cast, a NULL literal refused with inputType "VOID") and are BINARY, never null. Binding does not depend on the ANSI mode; `DISTINCT`, `OVER`, `GROUP BY`, `HAVING` and `ORDER BY` bind as for any aggregate, and `FILTER` falls back (card FL1-C2). Since unit SK1 it also declares the five sketch aggregates `theta_sketch_agg`, `theta_union_agg`, `theta_intersection_agg`, `hll_sketch_agg` and `hll_union_agg`, each BINARY, never null, under Spark's expected input types: no implicit cast for a typed argument, and an untyped NULL retyped to the parameter's own type. A missing optional argument takes Spark's default (`lgNomEntries` 12, `lgConfigK` 12, `allowDifferentLgConfigK` false) in the bound call, the output name and a refusal's `sqlExpr`. `theta_sketch_agg` takes ARRAY<INT>, ARRAY<BIGINT>, BINARY, DOUBLE, FLOAT, INT, BIGINT or STRING (any collation) and an INT; `hll_sketch_agg` INT, BIGINT, STRING or BINARY and an INT; `theta_union_agg` BINARY and INT; `theta_intersection_agg` BINARY; `hll_union_agg` BINARY and BOOLEAN; any other type is `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` with every parameter. Spark checks the ranges and the constancy of those arguments only at run time, so such statements bind (card SK1-C1). `DISTINCT`, `OVER`, `GROUP BY`, `HAVING` and `ORDER BY` bind as for any aggregate; `FILTER` (card FL1-C2) and `RESPECT NULLS` (card SK1-C2) fall back. |
| `src/regression.rs` | `regr_avgx` and `regr_avgy` take a NUMERIC pair and then `avg`'s result rule (`rules.rs::avg_rule`) over the converted x (`regr_avgx`) or y (`regr_avgy`): a DECIMAL gives avg's widened decimal (DECIMAL(10,2) gives DECIMAL(14,6)), every other type DOUBLE; nullable. |
| `src/sketch.rs` | Unit SK2. `kll_sketch_agg_<t>` and `kll_merge_agg_<t>` (t = `bigint`, `double`, `float`) take their input under Spark's expected input types (no implicit cast for a typed argument; an untyped NULL retyped) and are BINARY, never null; the argument types are checked before `k`; a NULL `k` is `DATATYPE_MISMATCH.UNEXPECTED_NULL` {exprName `k`, sqlExpr}; a `k` that is not foldable or lies outside 8 to 65535 falls back by name (cards SK2-C1, SK2-C3). `approx_top_k` (defaults 5 and 10000) and `approx_top_k_accumulate` (default 10000) take implicit casts, check their INT parameters before the item type, leave ranges and NULL bounds to run time, and are never null: `ARRAY<STRUCT<item, count BIGINT NOT NULL>>` and the four-field state struct. `approx_top_k_combine` with one argument prints `-1` for the missing bound (the dialect's spelling) and checks no range; with two it checks `maxItemsTracked` first (a literal that is not INT is `FAILED_FUNCTION_CALL`; out of range, NULL or not foldable falls back, card SK2-C2). |
| `src/ordered.rs` | Unit FWG1. The ordered-set aggregates. `percentile_cont` and `percentile_disc` require `WITHIN GROUP` (their rule receives the sort key, then the percentage): a numeric key gives DOUBLE, a year-month or day-time interval key gives that interval's widest type, an array percentage gives an array of it; always nullable; a percentage that is not foldable is `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT`, and one foldable but not a literal falls back (card FWG1-C3). `mode` takes its key from `WITHIN GROUP` or as its first argument and gives the key's type, nullable; its optional second argument `deterministic` is `NON_FOLDABLE_ARGUMENT` when not foldable, `DATATYPE_MISMATCH.UNEXPECTED_NULL` when NULL, and falls back when it is foldable but not a literal or a literal that is not BOOLEAN (card FWG1-C1). `listagg` (alias `string_agg`) takes `DISTINCT` and `WITHIN GROUP`, a STRING or BINARY input and an optional delimiter (NULL by default) of exactly the input's type and collation (`DATATYPE_MISMATCH.DATA_DIFF_TYPES` otherwise); its result is the input's type, always nullable; a delimiter that is not foldable is `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT`, and one foldable but not a literal falls back. |
