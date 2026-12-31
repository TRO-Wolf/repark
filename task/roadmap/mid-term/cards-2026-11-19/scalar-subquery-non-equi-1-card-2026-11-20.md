# SCALAR-SUBQUERY-NON-EQUI-1 — a correlated scalar subquery with a non-equality predicate fails in DataFusion's scalar_subquery_to_join

**Rating: proposed; the owner rates it.** Proposed S3, pending one probe of `UPDATE` and `DELETE` shapes on a v2 table,
as Fable's section 14 says.

**Date:** 2026-11-20. **Filed by:** the records clerk (`claude-haiku-5-5`), under Fable's guidance of 2026-11-20.
**Source:** Fable's consult reply (2026-11-20), section 14, kept outside the repository; the step 0 is
[task/wo/asof-join-1/](../../../wo/asof-join-1/map.md), and its guidance is
[guidance.md](../../../wo/asof-join-1/guidance.md).

**Status:** filed 2026-11-20; not dispatched.

**Severity: S3, pending the DML probe.** This is Fable's guidance under the owner's delegation, not an owner ruling.

## Finding

**[M] The refusal.** A correlated scalar subquery with a non-equality predicate fails in DataFusion's
`scalar_subquery_to_join` with a schema error. Spark answers. Main refuses in every non-equality shape measured, and
never returns a wrong row.

The message is DataFusion's internal one: `Optimizer rule 'scalar_subquery_to_join' failed caused by Schema error`.
The card should ask for a clean refusal at the least.

**The label path is not shown either way.** Every measured shape is a `SELECT`. The same subquery inside
`UPDATE ... SET c = (SELECT ...)` or a `DELETE`/`MERGE` predicate on an Iceberg v2 table was not measured by the
builder or the critic. If those refuse too, it is off the path.

## First step

One probe of the `UPDATE` and `DELETE` shapes on a local v2 table. It should run before the card's rating is final.

Step 0: [task/wo/asof-join-1/](../../../wo/asof-join-1/map.md).

## Append (2026-12-31): the refusal's text has changed

Measured by the records agent (`claude-opus-5-5`) on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live; raw outputs are outside the tree. From the draft update of the records clerk (`claude-sonnet-5-5`) of 2026-12-28, after finding R5 of the review of
#1735 at `96d719f7d` (`review/1735-96d719f7d.md` in the orchestrator's plan folder), which met the refusal in its
cell `scalar_corr` (Spark answers 64 rows).

- Views `sa` (ids 1 to 4) and `sb` (`(1, 10), (2, 20), (3, 30)`):
  `SELECT sa.id, (SELECT max(sb.v) FROM sb WHERE sb.id < sa.id) AS m FROM sa ORDER BY sa.id`. Spark 4.1.2 answers
  `(1, NULL), (2, 10), (3, 20), (4, 30)`; `staging` `b305724ef` refuses `UnsupportedOperationException: This feature
  is not implemented: Physical plan does not support logical expression ScalarSubquery(<subquery>)`.
- The card's recorded text (`Optimizer rule 'scalar_subquery_to_join' failed caused by Schema error`) is not what
  `staging` answers today. Still not measured: the UPDATE and DELETE shapes the card asks about.

Up: [map.md](map.md).
