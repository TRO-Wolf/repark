# map — repark-spark/src/dialect/distinct_window

## Purpose

The unit tests of the Spark door's DISTINCT window rule, `SparkDistinctWindow` (`spark_distinct_window`), in
[../distinct_window.rs](../distinct_window.rs). The rule refuses every window function written with DISTINCT, by
Spark's own error classes (FILTER and IGNORE NULLS get their own), and prints the window as Spark prints it.

## Contents

- [tests.rs](tests.rs) — `#[cfg(test)] mod tests;` in `../distinct_window.rs`, on a Spark session (`SparkDialect`
  and `SparkExtension`) over a twelve-row table `t` (`i`, `g`, `o`, `v`, `fl`, `dt`): every DISTINCT aggregate in a
  window (`sum`, `min`, `max`, `count`, `avg`, `bit_xor`, `collect_set`) refuses with `[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]`
  on every frame; the refusal text prints the window as Spark does, offsets as written; FILTER, IGNORE NULLS and
  DISTINCT on a Spark window function (`lag`, `nth_value`) refuse by Spark's classes; a DISTINCT window nested in a
  subquery, a CTE, an `IN`, a scalar subquery, a named `WINDOW` or an `ORDER BY` refuses; the non-DISTINCT twins and
  the DISTINCT aggregates outside a window keep their answers; the rule sits right after `type_coercion` and before
  `sliding_frame_rescan`.

Up: [../map.md](../map.md).
