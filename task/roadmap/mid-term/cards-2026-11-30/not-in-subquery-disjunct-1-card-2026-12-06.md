# Card NOT-IN-SUBQUERY-DISJUNCT-1: `NOT IN (subquery)` under `OR` or `CASE` selects rows Spark does not

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from the fresh verifier's note on PR #1484.

**Status:** filed, not dispatched. **Rating:** S1, not label-blocking (the owner, 2026-12-06, "Agree" to the
orchestrator's table of six ratings): a silent wrong answer on a read; the workload replay holds no `IN` or
`NOT IN` subquery.

**Status 2026-12-18:** contained by #1625 (unit CONT1). `NOT IN (subquery)` is refused anywhere but a whole top-level
condition, unless both sides are NOT NULL table columns, where the answer equals Spark's.

**Rating 2026-12-18:** S0 (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). In the
containment unit CONT1. Reach, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator: wrong under `OR` and under `CASE`; `CREATE TABLE AS
SELECT`, `INSERT ... SELECT` and a MERGE source into a merge-on-read table store the rows; a NULL outer key with a
subquery that holds no NULL is wrong too. `NOT (x IN ...) OR ...` is refused on this build.

## Divergence

A `NOT IN (subquery)` that is a whole top-level conjunct of a `WHERE` answers as Spark does. Anywhere else (under
`OR`, as a `CASE WHEN` condition, as `NOT (x IN (…)) OR …`) the query returns rows Spark 4.1.2 does not, with no
error. DataFusion 54.1.0 plans that position as a mark join and the filter reads `NOT mark OR …`. The mark has two
values: it is false, not `NULL`, when the subquery's result holds a `NULL` or the outer key is `NULL`, so
`NOT mark` is true where Spark's `NOT IN` does not select the row.

## Measured

Measured 2026-12-06 by the orchestrator on the v1.5.9 product (main `6379d8b97`) and Spark 4.1.2, ANSI on, over
`t(id, k, v)` = `(1, 1, 10), (2, 2, 20), (3, NULL, 30)`, `sn(x)` = `(1), (NULL)` and `s1(x)` = `(1)`:

| query, `SELECT id FROM t WHERE …` | Spark 4.1.2 | v1.5.9 |
|---|---|---|
| `k NOT IN (SELECT x FROM sn)` | no row | no row |
| `k NOT IN (SELECT x FROM sn) OR v > 100` | no row | ids 2, 3 |
| `k NOT IN (SELECT x FROM s1) OR v > 100` | id 2 | ids 2, 3 |
| `NOT (k IN (SELECT x FROM sn)) OR v > 100` | no row | ids 2, 3 |
| `CASE WHEN k NOT IN (SELECT x FROM sn) THEN true ELSE false END` | no row | ids 2, 3 |
| `k IN (SELECT x FROM sn) OR v > 100` | id 1 | id 1 |
| `coalesce(k IN (SELECT x FROM sn), true)` | id 1 | id 1 |

`SELECT id, k NOT IN (SELECT x FROM sn) FROM t` and its `IN` twin refuse on v1.5.9 ("Physical plan does not support
logical expression") where Spark answers; that is a refusal, not a wrong answer.

## Reach

- Reads on both doors that hold such a predicate. A write that selects through one (`INSERT … SELECT`, CTAS) stores
  the wrong rows.
- `DELETE` and `UPDATE` are refused on main for every subquery under `OR` (the G3-E8 guard), so main deletes
  nothing wrongly. PR #1484 routed those statements and its verifier found the wrong rows deleted; its delta
  declines the position.

## Not measured

A correlated subquery in these positions in a `SELECT`; `NOT EXISTS`; the native ANSI door; DataFusion 56.
