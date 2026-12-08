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
4. "Cannot fail" is declared per mode only with proof: no executed edge raises in that mode and the
   evaluation of Spark's expression has no raise path in it. Every other function is declared able to fail.
5. No evaluation, no batches, no session state, no setting read, and never a DataFusion or Arrow type.
6. No input can crash a rule: a deep type or a long argument list is refused with a `repark_error::Error`.

## What it may depend on

`repark-function-api`, `repark-types`, `repark-error`.

## Exit tests

- FN1: the crate's declared functions equal Spark on their recorded cells; every name of Spark's registry
  that belongs to this family is either declared or listed as not yet declared, and none is in two families.
