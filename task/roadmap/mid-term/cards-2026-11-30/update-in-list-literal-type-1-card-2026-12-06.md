# Card UPDATE-IN-LIST-LITERAL-TYPE-1: an `UPDATE` with an `IN` list fails when the `SET` literal is narrower than the column

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from the first verifier of PR #1498 (its
class (c) line 3), measured again by the orchestrator.

**Status:** filed, not dispatched. **Rating:** S2, not label-blocking (the owner, 2026-12-06, "Agree" to the
orchestrator's table of six ratings): a loud failure where Spark answers; nothing is written.

## Divergence

```sql
UPDATE ice.ns.u SET k = -1 WHERE id IN (1, 2, 3)
```

`k` is `BIGINT`. Spark 4.1.2 sets `k` on the three rows. RePark fails with an Arrow type error and leaves the table
as it was: copy-on-write "arguments need to have the same data type", merge-on-read "column types must match
schema types, expected Int64 but found Int32". The twin with an equality, `UPDATE ice.ns.u SET k = -2 WHERE id = 5`,
answers as Spark does. So the `IN`-list route does not widen the integer literal to the column's type.

## Measured

2026-12-06, Spark 4.1.2 + Iceberg 1.11.0, format v2, ANSI on, copy-on-write and merge-on-read. The table is
`CREATE TABLE ... AS SELECT id, id % 97 AS k FROM range(1, 11)`. The same on the v1.5.8 wheel and the v1.5.9
product, so it is not new in v1.5.9. The workload replay holds no such statement.

## Direction

A refusal where Spark answers. No wrong value is stored.

## Related

- [COW-UPDATE-UNMATCHED-1](cow-update-unmatched-1-card-2026-12-03.md): the `SET` type differing from the column's
  type on copy-on-write, fixed by #1485 for the rows a rewrite did not select.
- [DML-STRUCT-FIELD-1](dml-struct-field-1-card-2026-12-03.md), which meets the same two Arrow texts on struct
  assignments.
