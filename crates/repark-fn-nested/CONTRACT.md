# Contract: repark-fn-nested

## The one job

The declarations of Spark's array, map and struct functions, their generators and the higher-order functions: for each, its identity, the argument types it takes, the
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
   optimizer and the kernels exist (owner, 2026-12-08). One exception (owner, 2026-12-12): `array`, `map` and
   `named_struct` declare foldable, as Spark's `CreateArray`, `CreateMap` and `CreateNamedStruct` fold when every
   argument folds; the analyzer reads it only to decide whether an inline table's value or a `LIMIT` folds
   (unit IC1). The measured candidates are kept as records in
   `crates/repark-testkit/tests/fixtures/families/cannot-fail.md` and `properties.tsv`; they are not in force.
5. No evaluation, no batches, no session state, no setting read, and never a DataFusion or Arrow type.
6. No input can crash a rule: a deep type or a long argument list is refused with a `repark_error::Error`.
7. A higher-order function declares its lambda parameters through `variables`: given the other arguments
   and the lambda's written parameter count, the type and nullability of each parameter; its rule sees the
   lambda as an argument with the body's type and nullability. A parameter count it does not give is the
   analyzer's to refuse.
   `transform`, `filter`, `exists`, `forall`, `aggregate`, `reduce`, `zip_with`, `map_filter`,
   `transform_values`, `transform_keys`, `map_zip_with` and `array_sort` with a comparator declare their
   parameters this way; a form a rule cannot bind as Spark binds it falls back by name.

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
| `src/generate.rs` | The generators of unit GEN2, measured on Spark 4.1.2 (both ANSI modes alike). `stack(n, ...)`: fewer than two arguments is `WRONG_NUM_ARGS.WITHOUT_SUGGESTION` (expectedNum `> 1`); `n` must be exactly INT (`UNEXPECTED_INPUT_TYPE`, checked before foldability), foldable (`NON_FOLDABLE_INPUT`) and at least 1 (`VALUE_OUT_OF_RANGE`, range `(0, 2147483647]`, `CAST(NULL AS INT)` included); a foldable `n` that is not a literal falls back by name (card GEN2-C3). The output is `col0` .. `col<w-1>` with w = ceil((args - 1) / n), every column nullable; per column the first type that is not VOID retypes only an untyped NULL literal, and every other argument must have exactly that type (no widening across rows): otherwise it falls back, Spark's `STACK_COLUMN_DIFF_TYPES` being a condition the error crate lacks (card GEN2-C1). `inline(a)` and `inline_outer(a)`: `a` must be an ARRAY of STRUCT (`UNEXPECTED_INPUT_TYPE`, requiredType `"ARRAY<STRUCT>"`; `inline_outer` prints its `sqlExpr` as `inline(...)`); one column per field with the field's name as written; an array whose elements may be null makes every field nullable, recursively; `inline_outer` makes only the top-level columns nullable; an array of an empty struct falls back (card GEN2-C2). |
| `src/create.rs` | Since unit STR1, `arrays_zip`: every argument an ARRAY, else `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` with `paramIndex`, `inputSql`, `inputType`, `requiredType` "ARRAY" and `sqlExpr`; a NULL argument becomes a NULL literal of ARRAY<VOID> with a VOID field; the result is ARRAY<STRUCT<...>> with containsNull false, one field per argument named by its 0-based place, every field nullable, the whole nullable iff an argument is (st.N076, N079, N082, N094). The analyzer falls back where Spark would name a field from the argument. |
| `src/table.rs`, `src/build.rs` | Unit IC1: `array`, `map` and `named_struct` declare `foldable` through `Entry::foldable`, the exception of invariant 4; no other entry does, and the test kit's `properties.rs` holds the list (`FOLDABLE`) against `properties.tsv`. |
| `src/sketch.rs` | Unit SK2. `approx_top_k_estimate(state [, k = 5])` takes implicit casts, checks the four-field state struct (BINARY, INT, a supported item type, a STRING) and then that `k` is foldable (otherwise it falls back, card SK2-C1); `k` at or below 0 or NULL is Spark's run-time check; the result is `ARRAY<STRUCT<item, count BIGINT NOT NULL>>`, never null, even over a nullable state. |
