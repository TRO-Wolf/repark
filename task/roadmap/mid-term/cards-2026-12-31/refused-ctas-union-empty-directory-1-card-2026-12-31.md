# REFUSED-CTAS-UNION-EMPTY-DIRECTORY-1 — a CTAS over a UNION ALL that the memory pool refuses leaves an empty table directory

**Rating: proposed S4 (the review's rating for F6; proposed for the orchestrator, not yet rated by the owner).**
Nothing is stored: no data file, no snapshot, no listed table. Spark cannot open the leftover directory.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-29. **Found by:** the review of #1739 at `52d2fca2e`, finding F6 and section 4 (c)
(`review/1739-52d2fca2e.md` in the orchestrator's plan folder). **Measured:** by the review (12 of its 13 such
refusals on the head); again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, Hadoop
catalog `hc`. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

Under a pool of 128K and of 8K, on 2026-12-31:

| statement | outcome | `hc/db/<table>/` afterwards | `SHOW TABLES IN hc.db` |
|---|---|---|---|
| `CREATE TABLE hc.db.c… USING iceberg AS <the RIGHT nested-loop join>` | refused | absent | empty |
| `CREATE TABLE hc.db.u… USING iceberg AS SELECT id AS ai, id AS bi FROM A WHERE id < 3 UNION ALL <the join>` | refused | present, no file at all | empty |

The join is the one of POOL-REFUSAL-REMEDY-LINE-MISSING-1. By the review, Spark read 706 stored tables of both wheels
equal to RePark's read, and the 13 it could not open are these directories (`TABLE_OR_VIEW_NOT_FOUND`).

Not measured: a retry of the same CTAS over the leftover directory.

## Repair

A refused CTAS leaves no directory, as the plain form does, on every form. Proof: the second row leaves nothing, and
a later CTAS of the same name succeeds.

Up: [map.md](map.md).
