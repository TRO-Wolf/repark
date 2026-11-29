# GROUPBY-CONST-EMPTY-1 — a constant-only GROUP BY answers no row over an empty input (S1, 2026-11-29)

**Rating:** S1 (owner, 2026-11-29): a silent wrong answer, and a wrong store through `INSERT`, `INSERT OVERWRITE`,
CTAS, `writeTo(...).append()`, `MERGE` and Parquet writes.

**Form:** the owner's repaired variant B (2026-11-29), round 2. Round 1 built form A (keep the keys), which met the
answers but cost 9.86× on Iceberg and 5.34× on Parquet for `SELECT 'k', count(*) … GROUP BY 1`, because main answers
that query from row-count statistics; variant B as built missed the statistics path and collided with a user alias.

## The defect

When every `GROUP BY` key is a constant and the query has an aggregate, main answered one row over an empty input
where Spark 4.1.2 answers none, and wrote that row. DataFusion 54.1.0's `eliminate_group_by_constant` skips its
rewrite only when no key is required **and** there is no aggregate; with an aggregate it drops every constant key,
so the grouped aggregate becomes a global one. Main's optimised plan for `SELECT count(*) FROM e GROUP BY 'k'` is
`Aggregate: groupBy=[[]]`, and over an Iceberg table the physical plan is `PlaceholderRowExec` answering `[0]`.

Spark's rule (measured): a `GROUP BY` with at least one key answers zero rows over an empty input whatever the keys
are; only a key-less aggregate is global.

## The seat and the design

`crates/repark-core/src/session/df_guards.rs::unnest_safe_optimizer_rules` takes one arm for
`eliminate_group_by_constant`; the wrapper `KeepConstantKeys` lives in
`crates/repark-core/src/session/df_guards/constant_keys.rs` and keeps the rule's name, slot and `BottomUp` order. It
runs DataFusion's own rule. When the rewrite leaves the `Aggregate` with no key, the wrapper keeps that key-less
aggregate and puts a filter on a row count `> 0` above it, then the original projection:

- **Reuse:** the row count is the first aggregate that is `count(<literal>)` with a literal that is not NULL (any
  type: `count(*)`, `count(1)`, `count('x')`, `count(1.5)`), with no `DISTINCT`, no `FILTER (WHERE …)` and no
  `ORDER BY` inside. `count(NULL)`, `count(DISTINCT 1)`, `count(1) FILTER (WHERE id > 1)` and `count(id)` are not
  reused.
- **Added:** without one, it adds `count(COUNT_STAR_EXPANSION)` (an `Int64(1)`, the argument DataFusion's statistics
  path matches) under an alias from the optimizer's alias generator (`__repark_group_rows_<n>`), drawing again
  while a column of the aggregate's schema carries the name.
- **One pass:** at `datafusion.optimizer.max_passes = 1` it keeps the `Aggregate` as written (form A). The filter is
  made after `push_down_filter` ran, so at one pass an outer filter meets it only in the physical filter pushdown,
  which puts the parent's condition first and evaluates it over the phantom row (`HAVING 1 / count(*) = 1` raised
  `DIVIDE_BY_ZERO`). No second pushdown rule is added.

A column key beside a constant (`GROUP BY id, 'k'`) keeps DataFusion's rewrite. Every session (SQL, DataFrame,
`F.expr`/`selectExpr`, the native door) takes its optimiser rules through `context_with_df_54_1_rule_guards`.

**The fix depends on DataFusion keeping the hidden filter first in a merged condition.** At the default pass count
`push_down_filter` merges an outer `HAVING` or `WHERE` into the hidden filter with the child's condition first
(`Filter: count(Int64(1)) > Int64(0) AND …`), and the `AND` does not evaluate its right side over the filtered-out
row. A DataFusion change to either order brings the phantom-row errors back; the pins below catch it.

**The DataFusion 55.2 upgrade does not simply retire the wrapper.** 55.2.0 skips the rewrite whenever no key is
required, so the keys survive and the answers are right without the wrapper, but the plan is then form A's grouped
scan: retiring the wrapper brings back form A's cost (9.86× and 5.34× above). The bump unit walks
`crates/repark-core/src/session/df_guards/map.md` and re-runs these pins
([DEPS-1](deps-1-card-2026-10-26.md) step 1).

## Measured (Spark 4.1.2 against main 862d7155a and head 693502e00)

Grid: 1,904 cells in 8 sessions (New York and UTC, ANSI on and off, built LTZ and NTZ).

| class | cells | head moved on | moved off | changed | same |
|---|---:|---:|---:|---:|---:|
| TARGET | 798 | 766 | 0 | 32 | 0 |
| PROTECTED | 906 | 0 | 0 | 0 | 906 |
| OTHER | 200 | 0 | 0 | 0 | 200 |

Every head answer equals round 1's form A answer on all 1,904 cells. The 32 changed cells are `INSERT OVERWRITE` of
`GROUP BY DATE'2024-06-15'` (unpartitioned, partitioned static and dynamic) in all 8 sessions: with the row gone the
source is empty, and the existing empty-source guard in `crates/repark-spark/src/insert_overwrite.rs` refuses a
source holding a fallible `CAST` and keeps the prior rows. Main gives that refusal today for the same source with a
column key, where Spark empties the table.

| shape (New York, ANSI on) | Spark | main | head, default and `max_passes = 1` |
|---|---|---|---|
| `SELECT 'k', count(*) FROM e GROUP BY 'k'` | `[]` | `[['k', 0]]` | `[]` |
| `… HAVING 1 / count(*) = 1`, the `OR` form, `HAVING assert_true(count(*) > 0) IS NULL` | `[]` | raises | `[]` |
| `SELECT * FROM (… GROUP BY 'k') WHERE 1 / c = 1`, with `LIMIT 5` inside, with `AND rand() < 2` | `[]` | raises | `[]` |
| `SELECT 'k', 1 / count(*) …`, `ORDER BY 1 / count(*)`, `sum(1 / count(*)) OVER ()`, a join on `1 / g.c` | `[]` | raises or `[['k', 0]]` | `[]` |
| `SELECT (SELECT count(*) FROM e GROUP BY 'k')` | `[[None]]` | `[[0]]` | `[[None]]` |
| `groupBy(F.lit('k')).agg(F.count('*').alias('__repark_group_rows'))` over `e` | `[]` | `[['k', 0]]` | `[]` |
| `agg(sum('id').alias('__repark_group_rows_1'), max('id').alias('__repark_group_rows_2'))` over `e` | `[]` | `[['k', None, None]]` | `[]` |
| `count(NULL)`, `count(DISTINCT 1)`, `count(1) FILTER (WHERE id > 1)`, `count(id)` over one row | each `[['k', …]]` | equal | equal |

95 section-1 cells: head equals Spark on 94 at both pass counts; `IF(count(*) = 0, raise_error('phantom'), 1)` is
refused as main refuses it (`raise_error` is unresolved). Main equals Spark on 58.

Plans: all 582 TARGET plans with plan text keep the key-less aggregate under the row-count filter. Outside TARGET,
581 plans equal main's; the 419 that differ are all-constant keys with an aggregate over a non-empty input (answers
equal): 406 by the filter (and, where the count is added, its column and the projection that drops it), 12
subquery and `HAVING` shapes over a non-empty input where the plan around the filter changes too (an `EXISTS` main
folded to a one-row relation is planned, a scalar subquery's single-row guard splits partial and final, `HAVING
count(*) >= 0` merges into the filter), and 1 temp-view name.
`SELECT 'k', count(*) FROM t GROUP BY 1` over a table with exact row-count statistics still plans
`PlaceholderRowExec`, under a `FilterExec`.

Spark-door scoreboard: 16,645 cells, head equals main: 0 moved on, 0 moved off, 0 changed-unlike, 0 flaky.

**Cost** (10,000,000 rows, five runs per side through the exclusive measure lock, median of the per-run medians of
seven; ms):

| shape | Iceberg main | head | ratio | Parquet main | head | ratio |
|---|---:|---:|---:|---:|---:|---:|
| `SELECT 'k', count(*) … GROUP BY 1` | 2.96 | 3.27 | 1.10× | 4.26 | 4.67 | 1.10× |
| `SELECT count(*) …` | 2.48 | 2.45 | 0.99× | 2.79 | 2.80 | 1.00× |
| `SELECT 'k', count(*) … WHERE id >= 5 GROUP BY 1` | 34.73 | 34.93 | 1.01× | 34.39 | 31.91 | 0.93× |
| `SELECT count(*) … WHERE id >= 5` | 37.44 | 36.72 | 0.98× | 33.41 | 32.79 | 0.98× |
| `SELECT 'k', sum(id) … GROUP BY 1` | 30.09 | 31.48 | 1.05× | 31.63 | 32.40 | 1.02× |
| `SELECT sum(id) …` | 28.86 | 28.70 | 0.99× | 30.58 | 30.51 | 1.00× |
| `SELECT 'k', count(*), sum(id) … GROUP BY 1` | 32.64 | 32.58 | 1.00× | 32.58 | 32.90 | 1.01× |
| `SELECT 'k', max(id) … GROUP BY 1` | 30.82 | 31.12 | 1.01× | 5.01 | 5.52 | 1.10× |
| `SELECT 'a', 'b', count(*) … GROUP BY 'a', 'b'` | 5.09 | 5.52 | 1.09× | 3.51 | 3.88 | 1.10× |
| `groupBy(F.lit('k')).count()` | 4.88 | 4.71 | 0.97× | 4.83 | 5.26 | 1.09× |
| `GROUP BY id % 100` (control) | 55.11 | 54.84 | 1.00× | 55.93 | 55.07 | 0.98× |
| `GROUP BY id % 100, 'k'` (control) | 55.89 | 56.62 | 1.01× | 54.77 | 52.95 | 0.97× |

Every shape is within the owner's 1.15× bar. The seven constant-key shapes change plan by the filter only; the
statistics answer (`PlaceholderRowExec`) survives wherever main had it, and the global and control plans equal main's.

## Out of scope

- **GSET-EMPTY-1 (171 grid cells, not this seat):** a grouping-set list that holds `()` answers one row over an
  empty input, for column keys as well. The records clerk files its card.
- `first`, `any_value` and `raise_error` are unresolved in SQL; `grouping('k')` over `CUBE('k')` is refused;
  `INSERT OVERWRITE … PARTITION (d = DATE'…')` is refused; a `TIMESTAMP` literal key collected in a UTC session
  shows another wall time; `approx_count_distinct` estimates differ by one over 30 values.
- No DataFusion upgrade, no second pushdown rule, no vendored copy of a rule.

## Records

Evidence: [`task/wo/groupby-const-empty-1/evidence/`](../../wo/groupby-const-empty-1/evidence/) (`counts.json`,
`mutants.json`). Pins: `crates/repark-core/src/session/tests/df_guard.rs`,
`python/repark/tests/dataframe/test_groupby_const_empty_1.py`.
