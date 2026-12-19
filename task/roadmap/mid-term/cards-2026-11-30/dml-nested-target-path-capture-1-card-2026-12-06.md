# Card DML-NESTED-TARGET-PATH-CAPTURE-1: a nested column of the target, named in full, is captured by a subquery alias

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from the second verifier of the
DML-SUBQUERY-ALIAS-SHADOW-1 fix (PR #1498, finding B1) and from the step 0 measurement that followed it (both
`claude-opus-5-5`). The orchestrator reproduced both forms.

**Status:** filed, not dispatched. **Rating:** not rated. The orchestrator proposes S1, not label-blocking: it is
data loss, and it needs a struct or map column in the target, which the label's scalar tables do not have.

**Status 2026-12-18:** contained by #1625 (unit CONT1) inside a subquery, a derived table and a CTE: the name is
refused before planning, on both doors and every write kind. The same capture by a join alias outside a subquery is
open: card [JOIN-ALIAS-NESTED-PATH-CAPTURE-1](../cards-2026-12-18/join-alias-nested-path-capture-1-card-2026-12-18.md).

**Rating 2026-12-18:** S0 (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). In the
containment unit CONT1. Reach, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator: the full-name DELETE with `EXISTS` empties the
table on copy-on-write, merge-on-read and with ANSI off; with `NOT EXISTS` it removes no row where Spark removes
four; the bare `t.a.x` form is wrong on SELECT and `INSERT ... SELECT` (six rows where Spark has two). The
map-subscript form did not reproduce.

## Divergence

```sql
DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.sx AS st WHERE st.x = ice.ns.t.st.x AND st.y > 20)
DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.smm AS t WHERE t.k = ice.ns.t.m['x'] AND t.v > 20)
```

Spark 4.1.2 binds `ice.ns.t.st.x` and `ice.ns.t.m['x']` to the target: a full name skips every alias inside the
subquery, and the trailing parts stay a field path. RePark binds them inside the subquery:

- **Struct path.** The rewrite turns `ice.ns.t.st.x` into `t.st.x`, which DataFusion reads as the relation
  `st` and its column `x`, because its qualifier match ignores the part the inner alias does not have.
- **Map subscript.** The subscript spelling is not a compound identifier, so neither the rewrite nor #1498's rules
  read it. DataFusion matches `ice.ns.t` against the inner alias `t` the same way.

## Measured

2026-12-06, Spark 4.1.2 + Iceberg 1.11.0, format v2, ANSI on, every table read back on Spark; the same on v1.5.9's
product and on main after #1498. Struct path: `EXISTS` keeps no row where Spark keeps four of six, and
`NOT EXISTS` and `IN` keep every row where Spark removes some (50 cells of the verifier's attack, both write
modes, `DELETE` and `UPDATE`). Map subscript: `EXISTS` keeps no row where Spark keeps four of six.

Also measured, no table change: a correlated `EXISTS` inside a `SET` value reaches DataFusion's own `UPDATE`
planner and fails there with its text, where RePark's refusal should answer.

## Direction

RePark removes or keeps rows Spark does not. Not dispatched: the owner ruled on 2026-12-06 that the stopgap binder
measured in step 0 is not built; the fix is a name binder RePark owns, which binds a target reference once, by
Spark's rule. The step 0 tables (a 337-cell grid of Spark's bindings and the rule in seven lines) are in the
orchestrator's records and are filed with that unit.

## Related

- [DML-SUBQUERY-ALIAS-SHADOW-1](dml-subquery-alias-shadow-1-card-2026-12-06.md): the relation and column forms,
  fixed by refusal in #1498. Step 0 found two more forms on v1.5.9 that #1498 already refuses: scan pruning that
  reads `t.k` as the target where a subquery relation has a struct column `t`, and an aliased target that reads
  itself, unaliased, in the subquery.
- [DML-ALIASED-TARGET-FULL-NAME-1](dml-aliased-target-full-name-1-card-2026-12-06.md).
