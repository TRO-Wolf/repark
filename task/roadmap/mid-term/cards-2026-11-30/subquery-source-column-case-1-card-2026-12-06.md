# Card SUBQUERY-SOURCE-COLUMN-CASE-1: an upper-case column of a subquery's source binds to the `DELETE` target

**Date:** 2026-12-06. **Filed by:** the orchestrator (`claude-fable-5-2`), from the fresh verifier's cells on PR #1484.

**Status:** filed, not dispatched. **Rating:** S1, not label-blocking (the owner, 2026-12-06, "Agree" to the
orchestrator's table of six ratings): a `DELETE` removes other rows than Spark's; the workload replay holds no
subquery `DELETE`.

**Status 2026-12-18:** contained by #1625 (unit CONT1). Spark's rows on Spark-door reads, INSERT, INSERT OVERWRITE,
CREATE TABLE AS SELECT and MERGE sources. Refused, where Spark answers: the shape in a DELETE, on the native door and
in a case-sensitive MERGE source.

**Rating 2026-12-18:** S0 (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). In the
containment unit CONT1. Reach, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator: plain reads and `INSERT ... SELECT` are wrong too
(`SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)`: Spark every row, RePark the rows with `k = 2`); a
DELETE with `NOT EXISTS` removes more rows than Spark; copy-on-write, merge-on-read and ANSI off alike. The UPDATE
and `IN` forms are refused.

## Divergence

`ice.ns.uc` has columns `K` and `X`; the target `t` has a column `k`.
`DELETE FROM t WHERE EXISTS (SELECT 1 FROM ice.ns.uc WHERE K = 2)`: Spark 4.1.2 resolves `K` without regard to case
to `uc.K`, the subquery is not correlated, and every row of `t` is deleted. Main lowers `K` to `k`, does not find
it in `uc`, binds the target's `t.k`, and deletes only the rows with `k = 2`. With `WHERE k = 5` in the subquery
Spark deletes every row and main deletes none. The statement answers on main through the allow-list that predates
PR #1484, so the PR does not change it.

## Measured

Measured 2026-12-06 by PR #1484's verifier (`claude-opus-5-5`) on Spark 4.1.2, main's v1.5.9 product and the PR
head, format v2, copy-on-write and merge-on-read, every table read back on Spark: its grid cells 70, 71, 206 and
207. The orchestrator has not re-measured them. The same resolution refuses where Spark answers on the shapes the
PR newly routes (cells 69, 72, 123, 124 and their merge-on-read twins).

## Direction

Main deletes fewer rows than Spark in the measured cells. Whether a shape exists where it deletes more is not
measured.
