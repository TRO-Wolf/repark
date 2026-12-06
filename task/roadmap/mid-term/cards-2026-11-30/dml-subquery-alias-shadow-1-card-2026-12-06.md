# Card DML-SUBQUERY-ALIAS-SHADOW-1: a subquery alias equal to the target's table name empties the table

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from the second fresh verifier's cells on
PR #1484 (its class (c) line 1), measured again by the orchestrator.

**Status:** rated; the fix is being built on `fix/dml-subquery-alias-shadow-1` (2026-12-06). **Rating:** S0, the
highest (the owner, 2026-12-06, verbatim: "highest rating or most important"). The orchestrator reads that as
severity S0 on the review scale (severe wrong data on realistic input) and as first in the queue; the owner did not
say whether it blocks the label. The table shape is inside the label (Iceberg format v2, scalar columns, Spark
door, ANSI on). The workload replay holds no `DELETE` and no subquery in a write.

## Divergence

The target is `ice.ns.t`. The subquery reads another table under an alias equal to the target's bare name, and
names the target's column by its full name:

```sql
DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)
```

Spark 4.1.2 resolves `ice.ns.t.k` to the target, so the subquery is correlated and only the matching rows go.
RePark rewrites the full target name to the target's alias before it plans the predicate, and with no alias given
that alias is the bare table name `t`. Inside the subquery `t.k` then binds to `su AS t`, the predicate becomes
`t.k = t.k`, the correlation is gone, and `EXISTS` is true for every row.

## Measured

2026-12-06, Spark 4.1.2 + Iceberg 1.11.0, format v2, ANSI on, every table read back on Spark. The target holds ids
1 to 6 with `k` = 1, 2, NULL, 4, 5, -1; `ice.ns.su(k, y)` holds (1, 10), (2, 25), (5, 60).

| statement | write mode | Spark keeps ids | v1.5.9 product keeps | v1.5.8 wheel keeps |
|---|---|---|---|---|
| the statement above | copy-on-write | 1, 3, 4, 6 | none | none |
| the statement above | merge-on-read | 1, 3, 4, 6 | none | none |
| `... FROM ice.ns.su t WHERE t.k = ice.ns.t.k)` (no `AS`, no `y` filter) | copy-on-write | 3, 4, 6 | none | none |
| control: the first statement with the alias `q` | copy-on-write | 1, 3, 4, 6 | 1, 3, 4, 6 | 1, 3, 4, 6 |

The statement answers on main through the `DELETE` allow-list that predates PR #1484, so it is in every release
that carries that list; v1.5.8 and v1.5.9 are measured. The `UPDATE` twin and the scalar-subquery form are refused
on main (G3-E8). PR #1484 would route them and then change every row: that is its second verifier's finding F3,
and it is why that PR is not merged.

## Measured wider (2026-12-06, the orchestrator)

Fifteen neighbouring statements on Spark 4.1.2 and the v1.5.9 product, same fixture, a fresh table each, every
table read back on Spark. `t` stands for the target's bare name.

| statement | Spark | v1.5.9 product |
|---|---|---|
| `DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS T WHERE T.k = ice.ns.t.k AND T.y > 20)` (alias in upper case) | keeps 1, 3, 4, 6 | **keeps none** |
| `DELETE FROM ice.ns.t AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS a WHERE a.k = ice.ns.t.k AND a.y > 20)` (the target has an alias and the subquery reuses it), both write modes | refuses, `UNRESOLVED_COLUMN` | **keeps none** |
| `DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)`, both write modes | keeps 1, 2, 5 | keeps every row (deletes nothing) |
| `... WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)`, both write modes | keeps 1, 3, 4, 6 | equal |
| `... WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.y > 20)`, and the same with `ice.ns.t.k IN` | keeps 1, 3, 4, 6 | equal |
| `... AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS a WHERE a.k = a.k AND a.y > 20)` | keeps none | equal |
| `... EXISTS (... FROM ice.ns.su AS t WHERE t.k = ns.t.k ...)` (partial name) | keeps 1, 3, 4, 6 | refuses (G3-E8), table untouched |
| `... WHERE ice.ns.t.k > 1 AND EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.y > 50)` | keeps 1, 3, 6 | refuses (G3-E8), table untouched |
| `UPDATE ... WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)` | sets ids 2, 5 | refuses (G3-E8), table untouched |
| `UPDATE ... WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.y > 20)` | sets ids 2, 5 | equal |

So the wrong answers are in the `DELETE` allow-list's `EXISTS` and `NOT EXISTS` forms, in both write modes, with
or without an alias on the target, and without regard to the alias's case. `EXISTS` removes every row;
`NOT EXISTS` removes none. The `IN` forms are equal to Spark and every `UPDATE` form is equal or refused.

## Direction

With `EXISTS`, RePark deletes more rows than Spark: every row of the table in the measured cells. With `NOT EXISTS` it deletes fewer: none.

## Fix (proposed, not designed)

The seat is the target-name rewrite in `crates/repark-iceberg/src/write/predicate_dml.rs`
(`rewrite_target_refs_in_expr`) and the allow-lists that call it. The narrow form: refuse the statement when a
relation or alias inside a subquery equals the target's bare name or its alias and the predicate names the target
by its full name. `predicate_dml/residual.rs` already refuses the neighbouring case, a target alias that shadows
the subquery's relation, for scan pruning only. Step 0 measures every caller of the rewrite (`DELETE`, `UPDATE`,
metadata delete) before any edit.

## Related

- DML-SUBQUERY-UDF-1, PR #1484, whose verification found this. Its card is on that PR's branch.
- [SUBQUERY-SOURCE-COLUMN-CASE-1](subquery-source-column-case-1-card-2026-12-06.md): another name-resolution
  difference in a subquery `DELETE`, in the other direction.
