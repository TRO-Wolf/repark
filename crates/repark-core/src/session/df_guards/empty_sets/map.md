# map — repark-core/src/session/df_guards/empty_sets

## Purpose

GSET-EMPTY-1 (2026-11-30, S1, label-blocking), seat A, gated: the unit tests of
[../empty_sets.rs](../empty_sets.rs), `DropEmptyInputSets` (`repark_drop_empty_input_sets`). Card:
[gset-empty-1](../../../../../../task/roadmap/mid-term/cards-2026-11-29/gset-empty-1-card-2026-11-29.md); evidence:
[task/wo/gset-empty-1/](../../../../../../task/wo/gset-empty-1/); facade pins: `python/repark/tests/dataframe/test_gset_empty_1.py`.

## Design

- **The divergence.** Over an empty input, a grouping set holding `()` (any `ROLLUP`, any `CUBE`, or `GROUPING SETS`
  with `()`) answered one row: `count` 0, every other aggregate and key NULL. Spark 4.1.2 answers none, because its
  `Expand` emits one row per input row per set, so an empty input leaves the keyed aggregate with no group.
- **The cause is DataFusion's, by design.** No RePark rule adds the row. DataFusion 54.1.0's partial
  `GroupedHashAggregateStream` calls `init_empty_grouping_sets` when its partition saw no row, which interns the
  all-NULL `()` group ("standard SQL semantics for a grand total group"); `as_final` clears the grouping set, so
  the final aggregate only merges. 55.2.0 keeps this. `eliminate_group_by_constant` is not the cause: it never
  touches a `GroupingSet`.
- **The rule.** For an `Aggregate` whose one group expression is such a `GroupingSet`, it keeps the aggregate under
  `Filter(rows > 0)` and a `Projection` back to the aggregate's own schema, `__grouping_id` included. `rows` is
  `constant_keys.rs::row_count`: the first plain `count(<non-NULL literal>)`, else an added
  `count(COUNT_STAR_EXPANSION)` under an alias-generator name, read after the group columns and `__grouping_id`
  (`group_expr_len`). Only the phantom `()` row counts no row, so a real NULL-key group stays, and over a
  non-empty input the `()` row stays.
- **One guard per aggregate.** The rule owns its recursion (`transform_down_up_with_subqueries`, subqueries
  included). An aggregate is left alone when its parent is a filter with a `> 0` conjunct on one of its plain
  row counts (the same `rows > 0` expression), directly or through a column-only `Projection` (the shape `optimize_projections` leaves when it
  prunes `__grouping_id`). So passes 2 and 3 add nothing, and a user's `HAVING count(*) > 0` already counts.
- **The seat.** `../../df_guards.rs::unnest_safe_optimizer_rules` installs it right after `KeepConstantKeys`, in
  the `eliminate_group_by_constant` slot, only when `SessionExtension::drops_empty_input_sets()` is `true`: the
  Spark extension (`repark-spark`), not the default. **The native door (`repark.sql()`) keeps DataFusion's
  SQL-standard row**, the owner's word of 2026-11-30.
- **`max_passes`.** At 2 or more, `push_down_filter` merges an outer filter after the hidden one, so `10 / n` over
  the phantom row never runs. At 1 the rule still applies, so the plain cells answer no row, but the physical
  pushdown puts the parent's condition first and `10 / n` raises as on main. KeepConstantKeys instead keeps
  DataFusion's form at one pass. Both depend on DataFusion keeping the hidden filter first in a merged condition.
- **Cost.** A `FilterExec` and a `ProjectionExec` above the final aggregate, plus a `count(1)` in the partial and
  final aggregates when no plain count is there to reuse. No DataFusion rule stops firing.
- **What stays.** `INSERT OVERWRITE` from an empty-source `ROLLUP` now meets the empty-source overwrite guard,
  which refuses and keeps the prior rows where Spark empties the table: the same guard as GROUPBY-CONST-EMPTY-1's
  32 cells.

## Contents

- [tests.rs](tests.rs) — `#[cfg(test)] mod tests;` in `../empty_sets.rs`, on a core session with a test extension
  whose `drops_empty_input_sets()` is `true`: the empty-set shapes answer no row at the default, one and three
  passes (`10 / n` at two or more); the rule sits right after `eliminate_group_by_constant` and only with the gate;
  an extension-less session keeps the one row; a non-empty input keeps its `()` row, a NULL-key group and a
  group whose `count(x)` is 0; `GROUPING SETS ((id), (k))`, `k, ROLLUP(id)` and a global aggregate plan no guard;
  a plain `count(*)` is reused and anything else adds one count; three and five passes leave one guard per
  aggregate, nested and in a scalar subquery.
