# METADATA-COLUMN-SELECT-REFUSED-1 — a select of `_file` over `spark.table` or in a temporary view refuses, and a persistent `SELECT *` view is unreadable after ADD COLUMN

**Rating: proposed S2 (the review's rating for F5; proposed for the orchestrator, not yet rated by the owner).** Both
items refuse where Spark answers; neither answers wrong.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1738 at `cb96ed6c4`, finding F5
(`review/1738-cb96ed6c4.md` in the orchestrator's plan folder). **Measured:** by the review on its base and head
wheels, with no run counts; again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against
Spark 4.1.2 live with the Iceberg 1.11.0 runtime, Hadoop catalog `hc`. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

Over `hc.db.m18 (id INT, s STRING)` with 3 rows, on 2026-12-31:

| statement | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `spark.table("hc.db.m18").select("_file", "id")` | 3 rows | `[UNRESOLVED_COLUMN.WITH_SUGGESTION] … _file cannot be resolved. Did you mean one of the following? [id, s]` |
| `CREATE OR REPLACE TEMP VIEW mv19 AS SELECT _file, id FROM hc.db.m18`, then `SELECT * FROM mv19` | 3 rows | the same refusal |
| `SELECT _file, id FROM hc.db.m18` | 3 rows | 3 rows |

Item 2, over `hc.db.p19 (id INT)` with 2 rows, a persistent view, then `ALTER TABLE hc.db.p19 ADD COLUMN z INT` and a
read of the view:

| view | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `CREATE VIEW spark_catalog.default.pv19s AS SELECT * FROM hc.db.p19` | reads `(1), (2)` after the ADD COLUMN | `Error during planning: Source table contains 2 columns but only 1 names given as column alias` |
| `CREATE VIEW hc.db.pv19 AS SELECT * FROM hc.db.p19` | refuses the CREATE: `Creating a view is not supported by catalog: hc` | creates it; the read after the ADD COLUMN fails with the same text |

The second row's CREATE is the corpus's D9 (`docs/corpus/names-rule-2026-11-03.md`, line 153).

## Repair

Item 1: resolve the metadata columns on every road a SQL select resolves them. Item 2: a view keeps the columns it
was created with, as Spark's session catalog does. Proof: the cells above equal Spark's.

Up: [map.md](map.md).
