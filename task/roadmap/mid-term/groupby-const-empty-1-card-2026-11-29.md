# GROUPBY-CONST-EMPTY-1 — a constant-only GROUP BY answers no row over an empty input (S1, 2026-11-29)

**Rating:** S1 (owner, 2026-11-29): a silent wrong answer, and a wrong store through `INSERT`, `INSERT OVERWRITE`,
CTAS, `writeTo(...).append()`, `MERGE` and Parquet writes.

## The defect

When every `GROUP BY` key is a constant and the query has an aggregate, main answered one row over an empty input
where Spark 4.1.2 answers none, and wrote that row. DataFusion 54.1.0's `eliminate_group_by_constant` skips its
rewrite only when no key is required **and** there is no aggregate; with an aggregate it drops every constant key,
so the grouped aggregate becomes a global one. Main's optimised plan for `SELECT count(*) FROM e GROUP BY 'k'` is
`Aggregate: groupBy=[[]]`, and over an Iceberg table the physical plan is `PlaceholderRowExec` answering `[0]`.
DataFusion 55.2.0 changes the condition: it skips whenever no key is required, so the wrapper retires with that
upgrade.

Spark's rule (measured): a `GROUP BY` with at least one key answers zero rows over an empty input whatever the keys
are; only a key-less aggregate is global. Spark's optimiser replaces an all-constant key list with one literal key
(`HashAggregate(keys=[0#…])`), so the grouping survives.

## The seat

`crates/repark-core/src/session/df_guards.rs::unnest_safe_optimizer_rules` takes one arm for
`eliminate_group_by_constant`; the wrapper `KeepConstantKeys` lives in
`crates/repark-core/src/session/df_guards/constant_keys.rs`. It runs DataFusion's own rule and, when an `Aggregate`
that had keys comes back as a projection over an `Aggregate` with none, returns the original node unchanged. No
DataFusion helper is copied. A column key beside a constant (`GROUP BY id, 'k'`) keeps DataFusion's rewrite. Every
session (SQL, DataFrame, `F.expr`/`selectExpr`, the native door) takes its optimiser rules through
`context_with_df_54_1_rule_guards`, so the one arm covers every door.

## Measured (Spark 4.1.2 against main 862d7155a)

Grid: 1,904 cells in 8 sessions (New York and UTC, ANSI on and off, built LTZ and NTZ).

| class | cells | meaning |
|---|---|---|
| TARGET | 798 | main answers or stores one row, Spark none; all-constant keys, an aggregate, an empty input |
| PROTECTED | 906 | main equals Spark |
| OTHER | 200 | main differs from Spark for another cause (below) |

| shape (New York, ANSI on) | Spark | main |
|---|---|---|
| `SELECT count(*) FROM e GROUP BY 'k'` (also `1 + 1`, `NULL`, `upper('k')`, `current_date()`, typed literals) | `[]` | `[[0]]` |
| `SELECT sum(id), max(d) FROM e GROUP BY 'k'` | `[]` | `[[None, None]]` |
| `SELECT count(*) FROM f WHERE id > 5 GROUP BY 'k'` | `[]` | `[[0]]` |
| `SELECT id, (SELECT count(*) FROM e GROUP BY 'k') FROM f` | `[[1, None], [2, None]]` | `[[1, 0], [2, 0]]` |
| `… WHERE EXISTS (SELECT count(*) FROM e GROUP BY 'k')`, `… WHERE 0 IN (…)` | `[]` | both rows |
| `df.groupBy(F.lit('k')).count()` over an empty table | `[]` | `[['k', 0]]` |
| `INSERT INTO t SELECT count(*) FROM e GROUP BY 'k'` (and CTAS, append, Parquet) | stores nothing | stores `[0]` |
| `INSERT OVERWRITE t …` over a seeded table | empty | `[0]` |
| `MERGE INTO t USING (SELECT count(*) AS n FROM e GROUP BY 'k') …` over `[7]` | `[7]` | `[0], [7]` |
| `SELECT count(*) FROM f GROUP BY 'k'` (control) | `[[2]]` | `[[2]]` |
| `SELECT count(*) FROM e` (control) | `[[0]]` | `[[0]]` |

Main is already right on `WHERE false` and `LIMIT 0` inputs (the empty relation is propagated before the rule
runs), on `count(DISTINCT id) … GROUP BY 'k'`, `GROUPING SETS (('k'))`, mixed keys, a column holding a constant
(`withColumn(...).groupBy('run_date')`, a view, a CTE, a subquery alias), no aggregate, `distinct()` and
`dropDuplicates()`.

## Out of scope

- **GSET-EMPTY (171 grid cells, not this seat):** a grouping-set list that holds `()` (`ROLLUP`, `CUBE`,
  `GROUPING SETS (…, ())`, `GROUPING SETS (())`) answers one row over an empty input where Spark answers none, for
  column keys as well (`GROUP BY ROLLUP(id)`). The plan keeps its grouping set; the physical aggregate emits the
  `()` set's row. It needs its own card and rating.
- `first` and `any_value` are unresolved in SQL; `grouping('k')` over `CUBE('k')` is refused; `INSERT OVERWRITE …
  PARTITION (d = DATE'…')` is refused; a `TIMESTAMP` literal key collected in a UTC session shows another wall time;
  `approx_count_distinct` estimates differ by one over 30 values.
- No DataFusion upgrade, no vendored copy of the rule.

## Records

Evidence: [`task/wo/groupby-const-empty-1/evidence/`](../../wo/groupby-const-empty-1/evidence/) (`counts.json`,
`mutants.json`). Pins: `crates/repark-core/src/session/tests/df_guard.rs`,
`python/repark/tests/dataframe/test_groupby_const_empty_1.py`.
