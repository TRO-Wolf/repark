# map — repark-functions/src/integer_spark

## Purpose

File-backed submodules of `../integer_spark.rs` (Spark integer `+` / `-` / `*` overflow,
F-Y10-1). A rule that shares the integer UDF names but has its own seat in the analyzer lives
here so `integer_spark.rs` stays under its `check_rust_file_size` ceiling.

## Contents

- `fractional_division.rs` — **WO INTDIV-1 (2026-09-28):** `SparkFractionalDivision`
  (`spark_fractional_division`). Spark types `/` over two integers as DOUBLE; DataFusion types it
  as the integer operand type until `SparkExprSemantics` rewrites it, which runs after
  `TypeCoercion` and after `SparkIntegerOverflow`. Anything that reads the operand type first
  therefore baked integer math into the plan: the integer `ExprPlanner` armed `h * 2` over a
  derived-table, CTE or view column `h = id / 2` with truncating `CAST(h AS BIGINT)`s, and
  `TypeCoercion` cast a derived INT quotient to BIGINT for `sum(h)`. The rule is seated
  pre-coercion (first of the `analyzer_rules_with_higher_order_preparation` inserts, immediately
  before `higher_order_preparation`) and walks every plan node bottom-up with subqueries, so each
  scope's schema is DOUBLE before its parent is read:
  1. an integer `/` integer `BinaryExpr` (no lambda variable inside) becomes
     `CAST(l AS DOUBLE) / CAST(r AS DOUBLE)` — the same shape `SparkExprSemantics` produced, which
     then only adds its zero-divisor guard;
  2. a `__repark_spark_int_{add,sub,mul}__` call whose cast-wrapped operand is now a non-integer
     number is unarmed back to the plain `BinaryExpr` of the uncast operands, which the following
     `TypeCoercion` types as Spark does (DOUBLE).
  A plan with no `/` anywhere is returned untouched. The ANSI (Trino) door never seats the rule,
  so its integer division is unchanged; genuinely integral arithmetic never reaches either branch,
  so its overflow behaviour (`ARITHMETIC_OVERFLOW` under ANSI) is unchanged. The inline tests build
  the production analyzer order (the pre-coercion seat plus `analyzer_rules()`) over a
  BIGINT/INT fixture and pin Spark's recorded values and types.
  **R-INTDIV-1 fold (2026-09-28, owner ruling):** after each node's rewrite the rule rebuilds a
  `Values` node whose rows it retyped (`LogicalPlanBuilder::values`, so the node's schema
  reports DOUBLE), and re-conforms a `Dml` INSERT or UPDATE whose input column is now
  fractional while the target column is an integer: the input projection's expression (or a new
  projection over a bare input) gets `CAST(expr AS <column type>)` under its original name.
  DataFusion's INSERT/UPDATE planning had chosen that cast from the plan-time integer type of
  `/`, so it planned none when the types were equal, and the BIGINT store failed inside the
  writer. The cast is Spark's toward-zero store assignment; out-of-range, NaN and Infinity
  refuse (message class residue R-INTDIV-9). Only integer targets fed by a floating source in
  a plan that contains `/` are touched, so integral→integral and string stores are unchanged.
  Inline pins store into BIGINT and INT `MemTable`s.
- `negate.rs` — **SIMP1-NEG (2026-12-19):** `SparkIntegerNegate`
  (`spark_integer_negate`) rewrites `Expr::Negative` over TINYINT, SMALLINT, INT
  and BIGINT into `__repark_spark_int_negate__` (`spark_integer_negate_udf`):
  the input type is kept and NULL gives NULL; the minimum raises
  `[ARITHMETIC_OVERFLOW]` with ANSI on and wraps with ANSI off (Spark 4.1.2,
  measured). DataFusion 54.1.0's simplifier matches `Expr::Negative` only, so
  `(-A) & A`, `(-A) | A`, `(-A) ^ A` (`is_negative_of`) and `-(A & B)`,
  `-(A | B)`, `-(-A)` (`distribute_negation`) no longer fire on integers.
  The rule is seated after `TypeCoercion` in `analyzer_rules()` and appended
  by `install_integer_overflow` after `SparkIntegerOverflow`, so the Spark
  door, the native door and the repark-sql dialect all carry it. Safe literals, decimal,
  floating-point and interval operands keep their existing paths.
  For decimal arrays the analyzer lowers `negative()` to unary minus so that
  DataFusion 54.1.0 keeps the declared precision and scale on values and nulls.
  Its wrapping `negative()` kernel otherwise returns the default decimal type.
  `negative()` uses the same kernel under `__repark_spark_int_negative__`.
  The two spellings preserve field metadata and the requested names even in
  ROLLUP, CUBE and GROUPING SETS. Once a lambda variable has a signed integer
  type, both spellings check overflow in the body. Unresolved variables wait
  for binding. The identity fence protects residual bitwise expressions.
  DataFrame expressions carry the ANSI setting from column binding. At a
  V2 write, the outer projection or filter rebinds Column negations and
  `negative()` to the writer's mode. A parsed SQL minus keeps its setting.
  The writer rewrites a copy, so collecting the source still uses its own mode.
