# Card DML-SUBQUERY-ALIAS-SHADOW-1: a subquery alias equal to the target's table name empties the table

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from the second fresh verifier's cells on
PR #1484 (its class (c) line 1), measured again by the orchestrator.

**Status:** rated; fixed on main by refusal (#1498, merged 2026-12-06 on the owner's word after a second
verifier's two findings; the section "Fix (built 2026-12-06)" below). Not in a release: v1.5.8 and v1.5.9 carry
the defect. The forms still open are on
[DML-NESTED-TARGET-PATH-CAPTURE-1](dml-nested-target-path-capture-1-card-2026-12-06.md). **Rating:** S0, the
highest (the owner, 2026-12-06, verbatim: "highest rating or most important"). The orchestrator reads that as
severity S0 on the review scale (severe wrong data on realistic input) and as first in the queue. Label-blocking
(the owner, 2026-12-06, "Agree" to the orchestrator's table of six ratings). The table shape is inside the label (Iceberg format v2, scalar columns, Spark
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

## Fix (built 2026-12-06)

On `fix/dml-subquery-alias-shadow-1`. Evidence: [task/wo/dml-subquery-alias-shadow-1/](../../../wo/dml-subquery-alias-shadow-1/).

**The rule.** `crates/repark-iceberg/src/write/predicate_dml/target_scope.rs::rewrite_rebinds`. The target-name
rewrite `rewrite_target_refs_in_expr` asks it before it writes anything. It declines when a reference the rewrite
changes (`catalog.ns.table.col`) sits inside a subquery and one of these is true:

- the target has an alias: Spark 4.1.2 then refuses the full name (`UNRESOLVED_COLUMN`);
- a relation of that subquery, or of a subquery that holds it, shows the name the rewrite writes (an alias, or an
  unaliased table's last name part), compared without regard to case. A subquery whose `FROM` holds a join counts
  as such a relation.

When it declines, the rewrite returns false and each of its five callers makes no claim: `try_allowed_delete_in`,
`scalar_set_assignments`, `plain.rs::allowed_from_target`, `plain.rs::allowed_update_with` and
`meta_delete.rs::try_meta_delete_target`. A declined `DELETE` or `UPDATE` with a subquery in its `WHERE` then meets
the G3-E8 refusal before any write. A reference outside every subquery still rewrites. The rule has one seat: every
caller reaches it through the rewrite it already calls, and `#[must_use]` makes a new caller handle the decline.

**Delta 1 (2026-12-06, after the verifier's FAIL).** Three changes:

- **A1, a column captures the name.** Inside a subquery DataFusion reads the rewritten `t.k` as field `k` of a
  column `t` of the subquery's own relation before it looks outward, so a struct or map column named like the
  target (a temporary view is enough) still emptied the table on `EXISTS`; main did the same. A syntax rule cannot
  see columns, so the check sits where the identity statement is planned:
  `target_scope::refuse_inner_alias_column` walks every subquery of the planned `SELECT` and refuses with the G3-E8
  text when one reads a column named like the target alias, without regard to case. `DELETE` reaches it through
  `target_scope::identity_stream` (`collect_identity_pairs`), `UPDATE` through `lineage::analyzed_identity_update`.
  The `AS q` control reads no such column and still answers.
- **A2, a declined `SET` value.** Before, `scalar_set_assignments` declined it but G3-E8 reads only the `WHERE`, so
  the statement fell through to DataFusion's own `UPDATE` planner. Now `plain.rs::allowed_update_with` raises the
  refusal main already raises for a subquery `SET` value ("UPDATE with SET column = (SELECT ...) is not supported
  on this statement ..."), before any planner, the table untouched.
- **c1, a table named like its catalog.** A full name whose first part equals the alias (`ice.ns.ice.k` under
  `... FROM ice.ns.sv AS ice`) was never rewritten, so the rule did not look at it, and DataFusion bound it to the
  inner `ice`. The shadow rule now reads every full target name, rewritten or not, so it declines.

**Step 0.** 680 cells on Spark 4.1.2 + Iceberg 1.11.0, main's package and the fix's package, a fresh
table each, every table read back on Spark. The matrix is {`DELETE`, `UPDATE`} x {`EXISTS`, `NOT EXISTS`, `IN`,
`NOT IN`, a scalar comparison} x {no clash; a subquery alias equal to the target's name; the same in upper case; the
target's own alias reused; an unaliased table of the same name in `ice.ns2`; the clash one subquery above the
reference; the clash in a sibling subquery} x {the target named in full; `ns.t.k`; `t.k` or `a.k`; unqualified},
format v2 and ANSI on in both write modes, with 35 more shapes for the five callers (plain and metadata `DELETE`,
plain `UPDATE`, `SET` values, top-level names, the target in its own subquery, an aliased target, lambdas, quoted
aliases). ANSI off and format v3 hold a 23-cell sample each; 4 more cells test an explicit alias equal to the table
name.

| class | main | fix |
|---|---|---|
| equal to Spark | 160 | 144 |
| wrong rows | 38 | 6 |
| answers where Spark refuses, table changed | 27 | 10 |
| answers where Spark refuses, table unchanged | 4 | 0 |
| refused where Spark answers | 368 | 416 |
| both refuse | 83 | 104 |

Moves: 32 wrong-row cells and 21 answers where Spark refuses are now refused; 16 equal cells are given back (below);
no other cell moves. No refused cell changed its table's metadata. The 16 cells still unlike Spark on the fix are
the two new divergences below. The orchestrator's 15 statements: the 5 wrong on main (3 wrong rows, 2 answers where
Spark refuses) are refused with the table untouched, the 3 refused on main stay refused, 5 stay equal, and
`in_shadow_corr_full` in both write modes is given back.

**Cells given back** (equal to Spark on main; the G3-E8 refusal now, table untouched), in both write modes where
measured:

- `DELETE FROM ice.ns.t WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)`, also with
  `AS T` and with an unaliased `ice.ns2.t` (the `IN` forms are equal by coincidence of the key);
- the target itself in the subquery: `DELETE FROM ice.ns.t WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE
  ice.ns.t.id = 1)`, `DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.t WHERE ice.ns.t.id = 1 AND
  ice.ns.t.b = b)` and `UPDATE ice.ns.t SET v = -1 WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE
  ice.ns.t.id = 1)`;
- a back-quoted alias in another letter case: the card's `EXISTS` statement with ``ice.ns.su AS `T` `` (equal on
  main because the quoted name keeps its case).

The first verifier measured more families given back by the same rule, missing from the list above: the `NOT
EXISTS`, `IN` and `NOT IN` twins of the back-quoted alias; `NOT EXISTS` over the target itself (both write modes); a
subquery `FROM ice.ns.sv AS t` compared with a target column named `t`; and a `SET` value whose subquery reads the
target itself (scalar, `coalesce`, `+ 0`, `EXISTS`, `CASE WHEN EXISTS` on copy-on-write; scalar, `coalesce`, `+ 0`
on merge-on-read). Since delta 1 those `SET` statements meet the `SET column = (SELECT ...)` refusal, not
DataFusion's `UPDATE` planner. Delta 1 gives back one more family, in both write modes: a subquery over a relation with a struct
column named like the target where the user writes the short name, `DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM
ice.ns.ss AS q WHERE q.k = t.k AND q.y > 20)`. Spark binds that `t.k` to the struct field too, so main was equal;
the plan check cannot tell it from a rewritten name and refuses it.

**Delta 1 measured** (Spark 4.1.2, main's package, round one's and delta 1's; 114 cells: the verifier's five forms x
{struct column, map column, temporary-view column, scalar column} x {target unaliased, aliased}, 11 `SET`-value
shapes and 6 controls, both write modes). Round one -> delta 1: wrong rows 29 -> 0, answers where Spark refuses 3 ->
0, refused with a table change 0 -> 0. Each declined statement raises the G3-E8 text (84 cells) or the `SET` refusal
(20); none reaches DataFusion's `UPDATE` or `DELETE` planner. The `AS q` controls and the catalog-named control stay
equal. Step 0's 680 cells on delta 1: every cell keeps its class.

**What stays unlike Spark** (measured alike on main and on the fix's package; outside this card's rule):

- **New: a correlated `NOT IN` keeps a row whose key is `NULL`.** `DELETE FROM ice.ns.t WHERE k NOT IN (SELECT q.k
  FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k AND q.y > 20)`: Spark keeps ids 2 and 5; RePark keeps 2, 3 and 5. Row 3
  has `k` NULL, its correlated set is empty, and Spark's `NOT IN` over an empty set is true. The `q.k = t.k`
  spelling, which the rewrite never changes, is wrong the same way, so the cause is the correlated `NOT IN` plan,
  not the rewrite. Both write modes, ANSI on and off, format v2 and v3. RePark deletes fewer rows than Spark. It
  needs its own card.
- **New: an aliased target named in full outside a subquery.** `DELETE FROM ice.ns.t AS a WHERE ice.ns.t.k > 1`
  (the plain identity path), `... WHERE ice.ns.t.id >= 4` (the metadata delete), `... WHERE ice.ns.t.k IN (SELECT x
  FROM ice.ns.s1)` and `UPDATE ice.ns.t AS a SET v = -1 WHERE ice.ns.t.k IN (SELECT x FROM ice.ns.s1)`: Spark refuses
  (`UNRESOLVED_COLUMN`), RePark writes the rows the alias selects. An explicit alias equal to the table name
  (`ice.ns.t AS t`) does the same, also inside a subquery without a clash, because the rewrite cannot tell it from no
  alias. The fix keeps every reference outside a subquery working, as the brief rules, so it leaves these; they
  need their own card.
- The refusals where Spark answers stay: the declined shapes (the G3-E8 text; answering them as Spark does is a
  separate card line), a partial name (`ns.t.k`), a scalar subquery, a nested or a sibling subquery, every `UPDATE`
  form but the uncorrelated `IN`, and a subquery in a `SET` value (DataFusion: "Physical plan does not support
  logical expression InSubquery"; on merge-on-read Spark refuses that one too).
- Measured and equal on both: a lambda parameter named as the alias (`exists(array(1, 2), t -> t = ice.ns.t.k)`).

## Related

- DML-SUBQUERY-UDF-1, PR #1484, whose verification found this. Its card is on that PR's branch.
- [SUBQUERY-SOURCE-COLUMN-CASE-1](subquery-source-column-case-1-card-2026-12-06.md): another name-resolution
  difference in a subquery `DELETE`, in the other direction.
