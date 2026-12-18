# Card DML-ALIASED-TARGET-FULL-NAME-1: an aliased target named in full writes where Spark refuses

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from step 0 of the
DML-SUBQUERY-ALIAS-SHADOW-1 fix (its builder, `claude-opus-5-5`, measured the cells) and from PR #1484's first
verifier, which saw the same on main's routes.

**Status:** filed, not dispatched. **Rating:** S2, not label-blocking (the owner, 2026-12-06, "Agree" to the
orchestrator's table of six ratings): RePark accepts a name Spark rejects and then changes the rows the statement
plainly means.

**Status 2026-12-18:** contained by #1625 (unit CONT1): Spark's own `UNRESOLVED_COLUMN`, on the Spark door for every
spelling and on the native door for the full name. The native door still commits a DELETE that names the target by
part of its name: card
[NATIVE-DML-ALIASED-TARGET-PARTIAL-NAME-1](../cards-2026-12-18/native-dml-aliased-target-partial-name-1-card-2026-12-18.md).

**Rating 2026-12-18:** S0 (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). In the
containment unit CONT1. Reach, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator: the DELETE and the UPDATE, the `IN`-subquery UPDATE
among them, commit where Spark refuses, on copy-on-write, merge-on-read and with ANSI off. Reads refuse on both
engines.

## Divergence

```sql
DELETE FROM ice.ns.t AS a WHERE ice.ns.t.k > 1
UPDATE ice.ns.t AS a SET v = -1 WHERE ice.ns.t.k IN (SELECT x FROM ice.ns.s1)
```

Once a target has an alias, Spark 4.1.2 no longer resolves its full name and refuses the statement
(`UNRESOLVED_COLUMN`). RePark rewrites the full name to the alias and writes. Inside a subquery the
DML-SUBQUERY-ALIAS-SHADOW-1 fix declines this; outside a subquery, at the top level of the `WHERE`, it does not,
because a plain statement that is declined there has no refusal to fall back on.

## Measured

2026-12-06, Spark 4.1.2 + Iceberg 1.11.0, format v2, ANSI on, every table read back on Spark. Ten cells answer
with a table change where Spark refuses, the same on main's v1.5.9 product and on the alias-shadow fix: a plain
`DELETE`, a metadata-only `DELETE`, a `DELETE ... IN (subquery)` and an `UPDATE ... IN (subquery)` with the full
name at the top level, each in copy-on-write and merge-on-read; and two cells where the alias is spelled the same
as the table name (`DELETE FROM ice.ns.t AS t ...`), one of them with the full name inside a subquery.

## Direction

RePark writes where Spark refuses. The rows changed are the ones the alias selects.

## Related

- [DML-SUBQUERY-ALIAS-SHADOW-1](dml-subquery-alias-shadow-1-card-2026-12-06.md), whose step 0 measured this.
