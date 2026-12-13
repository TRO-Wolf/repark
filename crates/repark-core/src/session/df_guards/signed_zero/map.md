# map — repark-core/src/session/df_guards/signed_zero

## Purpose

SIGNED-ZERO-NORMALIZE-1 part A (2026-11-11). Spark compares `-0.0` and `0.0` as equal; arrow's
float kernels and DataFusion's `ScalarValue` order them by totalOrder. This directory holds the
literal seats that make every float comparison against a zero literal answer with IEEE equality.
Part B part 1 (2026-11-12) adds the key seat and its UDF: every flat FLOAT/DOUBLE key treats `-0.0`
and `0.0` as one value and every NaN as one value, greatest, as Spark does. Design: the unit's order and sketch
under `task/wo/signed-zero-normalize-1/`.

## Contents

- [../signed_zero.rs](../signed_zero.rs) — the module root. Each seat is installed inside `Switched`,
  which reads the door's `SignedZeroPolicy` (`literals` for seats 1/1b, `keys` for seat 2; the
  `SessionExtension::signed_zero_policy` hook, both `true` on the Spark door and on native, no user
  config, so a `SET` cannot reach it) and answers `Transformed::no` at the root when off; the rule
  list is the same on every door. `register_normalize_zero` registers the UDF beside
  `register_repark_isnan`; `key_seat` is appended after the loop in `unnest_safe_optimizer_rules`,
  so seat 2 runs last in every pass. `install_literal_seat` adds seat 1 to
  a built session; `../df_guards.rs` calls it from `finish_session_build` (after the dialect's
  `on_session_built`, so after the door rules and `FoldSparkNumericCasts`) and pushes seat 1b
  right after each `simplify_expressions` in `unnest_safe_optimizer_rules`.
- [literals.rs](literals.rs) — `signed_zero_literals`, one rule object that is both the analyzer
  rule (seat 1) and the optimizer rule (seat 1b). A zero operand is a `Float32`/`Float64` zero
  literal, a `Cast`/`TryCast` to a float type of a literal whose `cast_to` value is a zero, or
  `Negative` of either. The rewrite, with `e` the other operand: `e < z` → `e < -0.0`,
  `e <= z` → `e <= +0.0`, `e > z` → `e > +0.0`, `e >= z` → `e >= -0.0`, `e = z` → the bound
  pair `e >= -0.0 AND e <= +0.0`, `e <> z` → `e < -0.0 OR e > +0.0`, `<=>` → `e IS NOT NULL AND`
  the pair, `IS DISTINCT FROM` → `e IS NULL OR` the complement. A zero on the left is swapped.
  `IN` drops its zero items and adds the pair (`NOT IN`: the complement); a zero `IN` operand
  becomes the disjunction of its comparisons. `BETWEEN` with a zero side, and a simple `CASE` whose
  operand or a `WHEN` is a zero, expand first. The output is canonical, so a second pass is the
  identity (`Transformed::no`). NaN results do not move: NaN sits outside `[-0.0, +0.0]` under
  totalOrder. Rules: `NamePreserver` keeps every output name; a node with no candidate is not
  rebuilt; a rewrite that would repeat a volatile operand is skipped; a `GroupingSet` (`ROLLUP`, `CUBE`,
  `GROUPING SETS`) has each member rewritten under that member's own saved name, since an alias on
  the set itself is invalid (delta, verifier B1); a bare float key stays part B's. It visits `Filter`, `TableScan.filters` (prepared plans), join
  filters, projections and subqueries. As seat 1b it re-runs `SimplifyExpressions` on each node it
  rewrites, so a fold-made zero leaves nothing for the next pass: an `IS NOT NULL` on a non-null
  operand used to cost a third optimizer pass (cost case (b), `evidence/item4/cost.md`). **SIGNED-ZERO-CONST-COMPARE-1 (2026-11-14):** the optimizer form also sits before `simplify_expressions` (`df_guards.rs`), where it first folds each column-free, non-volatile float operand of a comparison alone (`ExprSimplifier` on the session config) and substitutes the result only when it is a float zero; a folded NaN or other non-zero is never substituted. Foldable kinds: literal, alias, cast, try-cast, negation, binary and scalar function. The analyzer form is unchanged. **CAST-LITERAL-UNWRAP-1 (2026-11-16):** the re-run is preceded by `cast_shield::shield_plan`, so it cannot unwrap a narrowing cast the rewrite exposed ([../cast_shield/map.md](../cast_shield/map.md)).
- [udf.rs](udf.rs) — `__repark_normalize_zero__` (name in `repark_common::udf_names`): one
  `Float32`/`Float64` argument, the input's field and nullability, `Immutable`. NULL passes, any NaN
  becomes the canonical positive NaN, `-0.0` becomes `+0.0`, every other value keeps its bits
  (`repark_common::float_canon`, shared with `is_duplicated` and `freqItems`). The kernel returns
  the input array itself when nothing needs a change; otherwise one pass. `simplify` collapses a
  directly nested call.
- [keys.rs](keys.rs) — seat 2, `signed_zero_keys` (`ApplyOrder::BottomUp`). Wraps each float key:
  `Aggregate` group expressions (each `GroupingSet` member under its own name), distinct aggregate
  arguments and aggregate `ORDER BY` keys; `Join::on` pairs (null-aware anti joins too, Q1) and the
  join filter's comparisons; `Window` partition and order keys and distinct arguments; `Sort` and
  `Repartition` keys; non-literal comparisons, `BETWEEN`, `IN` lists and simple `CASE` in `Filter`,
  `Projection`, aggregate and window expressions; a surviving `Distinct::All` and a distinct
  `RecursiveQuery` through a projection. Never a literal (a NaN or `-0.0` literal in a key slot is
  canonicalised in place), a plain value, a function argument or `TableScan.filters`. Names:
  `NamePreserver` in `Projection`, `Aggregate` and `Window` only. Fast exit (guard (a)): a node
  whose inputs carry no float column and whose expressions hold no float cast, float literal,
  function call or placeholder is left alone. Idempotence: a key that is already a call, or a
  column whose defining expression below (through `Projection`, `Aggregate` group keys,
  `SubqueryAlias`, `Window`, `Filter`, `Sort`, `Limit`, `Repartition`, `Join`) is one, is skipped.
  **SIGNED-ZERO-UPDATE-IN-LIST-1 (2026-12-01):** `rewrite_dml` is the one exception to "never
  `TableScan.filters`". On a `Dml` `DELETE` or `UPDATE` it runs the same comparison rewrite over
  the filters of every scan of the target (scope: the provider's full schema, qualified by the
  scan's name). DataFusion's `extract_dml_filters` hands the provider the `Filter` conjuncts AND
  every target scan filter; with an `Inexact` provider (the Iceberg fork's), `push_down_filter`
  copied the raw `v IN (w)` (simplified to `w = v`) into the scan before this seat wrapped the
  `Filter`, so the delete and update predicate also held the bit comparison and missed a `-0.0`
  row against `0.0` and a NaN against `-NaN`. `SELECT`, `MERGE` and the plain identity
  `UPDATE … WHERE v = w` never pass scan filters as a predicate. Evidence:
  [task/wo/signed-zero-update-in-list-1/](../../../../../../task/wo/signed-zero-update-in-list-1/evidence/counts.json).
- [key_tests.rs](key_tests.rs) — P5r over a MemTable (±0, both NaN signs, NULL, 1.5, on `DOUBLE`
  and `FLOAT`): every node kind against the Spark truth, integer-derived keys, `DISTINCT ON`,
  a recursive `UNION`; the `keys`-off session (bit-pattern keys) and a `SET` that cannot reach the
  policy (`max_passes = 0` and `skip_failed_rules = true` refused at `SET` and at build, delta round; delta 2: every other spelling, and a value written straight into the
  session config, leaves the next query refused by the analyzer rule); group, distinct and set outputs store `+0.0` while `UNION ALL` and projections keep the
  stored bits; P6 one wrapper per key with a second optimize the identity, names, qualifiers and
  types equal to the keys-off plan, `PREPARE`/`EXECUTE`, a view, a hand-built `Repartition`; a
  float literal key (`PARTITION BY`, window and `Sort` `ORDER BY`, `ROLLUP`, `GROUPING SETS`,
  `count(DISTINCT 0.0)`, an aggregate `ORDER BY`) canonicalised in place with no wrapper; the
  guard (d) pins (no provider takes a wrapped filter as `Exact`, the Filter stays above a Parquet
  scan, rows equal the truth); the kernel's fast path (same `ArrayRef`), null buffer, bits, scalar
  input and field.
- [tests.rs](tests.rs) — P1 on a core session over an eight-row MemTable (±0, NULL, NaN, ±Inf,
  1.5, -2.5): eight operators × nine zero shapes (float, signed, integer, exponent, string and
  integer casts, two folded) × `DOUBLE`/`FLOAT` × side × `NOT`, against the Spark truth (zeros
  equal, NaN greatest and equal to itself, NULL rules of each operator); lists, ranges, simple
  `CASE`, computed operands, literal against literal; native `PREPARE`/`EXECUTE`; names; the
  fixpoint of both seats; seat 1b on a folded zero; seat 1b's output costs no further pass; one
  pin per grouping-set kind against the Spark truth, and their names; a volatile operand
  (`random()`) under `=`, `<>`, `<=>`, `IN`, `BETWEEN` and simple `CASE` stays unrewritten while
  `random() < 0.0` rewrites, so the operand is never repeated. **SIGNED-ZERO-UPDATE-IN-LIST-1 (2026-12-01):** `InexactTable` (a `MemTable` whose pushdown is `Inexact`, as the Iceberg fork's) pins `DELETE` and `UPDATE` with `x IN (y)`, `x IN (y, 5.0)`, `x IN (5.0, y)` and `NOT (x NOT IN (y))`, both orders, on `DOUBLE` and `FLOAT` (16 forms, rows ±0 pairs, NaN/-NaN, NULLs), and the seat's plan: each target scan filter carries both wrappers and a second rewrite is the identity. **SIGNED-ZERO-CONST-COMPARE-1 (2026-11-14):** four more pins: `two_folded_constant_zeros_compare_as_one_value_on_both_float_types` (21 shapes: the operators, `IN`, `BETWEEN`, both `CASE` forms, a scalar subquery, `nested`/`dec`, FLOAT, and two must-not-move cells), `a_folded_constant_comparison_keeps_its_output_name`, `a_folded_nan_operand_is_not_rewritten` (the first three failed on main) and `an_aliased_constant_operand_folds_like_a_bare_one`; `seat_1b_hands_the_next_pass_a_simplified_plan` now counts four seat runs, two per pass.

## Part B part 1 outside this directory (their maps are at their size baselines)

- `repark-core/src/extension.rs` (now `pub mod extension`) — `SignedZeroPolicy` and
  `SessionExtension::signed_zero_policy`; `contains_normalize_zero`, which
  `repark-spark/src/view_ddl/temp_view.rs`'s `ReplanningTempView` asks before it answers `Exact`, so
  no provider in use takes a wrapped filter as `Exact` (guard (d), option (a), ruled 2026-11-12).
  `SparkExtension` (`repark-spark/src/extension.rs`) and `NativeDoorTypes`
  (`repark-python/src/session_runtime.rs`, where the native carve-out would set `keys` off) set
  both switches on.
- `repark-common/src/float_canon.rs` — the one canonicalisation, re-exported as
  `repark_core::float_canon` and used by `freq_items.rs` and `repark-python`'s `is_duplicated.rs`;
  `repark-common/src/udf_names.rs` holds `NORMALIZE_ZERO_NAME`.
- `df_guards.rs` and `session.rs` — registration, the seat order and the policy hand-off.

