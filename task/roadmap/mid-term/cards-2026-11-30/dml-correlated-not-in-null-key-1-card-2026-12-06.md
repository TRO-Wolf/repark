# Card DML-CORRELATED-NOT-IN-NULL-KEY-1: a correlated `NOT IN` keeps the row whose key is `NULL`

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from step 0 of the
DML-SUBQUERY-ALIAS-SHADOW-1 fix (its builder, `claude-opus-5-5`, measured the cells).

**Status:** filed, not dispatched. **Rating:** S1, not label-blocking (the owner, 2026-12-06, "Agree" to the
orchestrator's table of six ratings): a `DELETE` leaves a row Spark removes; the workload replay holds no
`DELETE`.

**Status 2026-12-18:** contained by #1625 (unit CONT1). Spark's rows for a deterministic integer, decimal or string
key over a plain subquery; every other correlated `NOT IN` is refused before anything is written.

**Rating 2026-12-18:** S0 (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). In the
containment unit CONT1. Reach, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator: the DELETE is wrong on copy-on-write, merge-on-read
and with ANSI off; SELECT and `INSERT ... SELECT` drop the row with the NULL key that Spark keeps. The UPDATE form
is refused.

## Divergence

```sql
DELETE FROM ice.ns.t WHERE k NOT IN (SELECT q.k FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k AND q.y > 20)
```

For the row whose `k` is `NULL` the correlated set is empty, and `NOT IN` over an empty set is true, so Spark
4.1.2 deletes that row. RePark keeps it. No alias clashes here, and the spelling `q.k = t.k`, which no rewrite
touches, is wrong the same way: the cause is how the correlated `NOT IN` is planned, not the target-name rewrite.

## Measured

2026-12-06, Spark 4.1.2 + Iceberg 1.11.0, every table read back on Spark. The target holds ids 1 to 6 with `k` =
1, 2, NULL, 4, 5, -1; `ice.ns.su(k, y)` holds (1, 10), (2, 25), (5, 60). Spark keeps ids 2 and 5. Main's v1.5.9
product and the alias-shadow fix both keep 2, 3 and 5. Six cells: the full-name and the bare-name spelling on
format v2 copy-on-write and merge-on-read (ANSI on), the full-name spelling with ANSI off and on format v3.

## Direction

RePark deletes fewer rows than Spark: the `NULL`-key row stays.

## Related

- [DML-SUBQUERY-ALIAS-SHADOW-1](dml-subquery-alias-shadow-1-card-2026-12-06.md), whose step 0 found this.
- [NOT-IN-SUBQUERY-DISJUNCT-1](not-in-subquery-disjunct-1-card-2026-12-06.md): the two-valued `NOT IN` on a read.
