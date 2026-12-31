# SPARK-DOOR-MISSING-RELATION-CLASS-1 — a missing relation refuses with the planner's text and no `TABLE_OR_VIEW_NOT_FOUND` class

**Rating: proposed S3 (the review rated F3 S2; the orchestrator proposes S3 because Spark refuses too and only the
class and text differ; not yet rated by the owner).** The refusal is right; its text and class are not Spark's, so code
that catches `TABLE_OR_VIEW_NOT_FOUND` misses it. The corpus holds the same difference as D11, an S3 candidate
(`docs/corpus/names-rule-2026-11-03.md`).

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the clerk's draft update of
2026-12-30 for the register row EX-IO-8. That row is the existing record ("missing-table reads share the exception
type with Spark but not the text", `docs/spark-sql-iceberg-parity.md`); this pull request writes no register entry,
so the measurement is filed as the card the draft proposed. **Found by:** the review of #1740 at `78bb1b016`, finding
F3 and section 5 (`review/1740-78bb1b016.md` in the orchestrator's plan folder), and unit AL1 (`handback/al1.md`,
"For the owner"). **Measured:** by the review on `staging` `dfeda8855` and the head of #1740, 16 forms in two
sessions; again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live
at its default settings. Raw outputs are outside the tree.

**Status:** open; a ruling first (AL1: the rewrite would change every missing relation's refusal and the pins that
hold it).

## Finding

On 2026-12-31, a name `nx_rec4` that was never made:

| call | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `spark.sql("SELECT * FROM nx_rec4")` | `[TABLE_OR_VIEW_NOT_FOUND] The table or view nx_rec4 cannot be found. …` | `AnalysisException: Error during planning: table 'spark_catalog.default.nx_rec4' not found`, no class |
| `spark.table("nx_rec4")` | the same class | the same text, no class |
| `spark.read.table("nx_rec4")` | the same class | the same text, no class |

The review's wider count (16 forms against an alias and a never-made name, a default and a second-catalog session):
Spark refuses 14, all `TABLE_OR_VIEW_NOT_FOUND` except `DROP VIEW` in the Iceberg session (`VIEW_NOT_FOUND`); RePark
gives the classless text above on `spark.sql`, `spark.table`, `read.table`, `INSERT INTO` and a SQL join, a second
classless text naming `datafusion.public` on subqueries in `selectExpr`, string `filter` and `F.expr` (see
SPARK-DOOR-EXPR-SUBQUERY-RELATION-1 in this folder), `[VIEW_NOT_FOUND]` on `DROP VIEW`, and
`[TABLE_OR_VIEW_NOT_FOUND]` on `cacheTable`, `isCached`, `getTable`, `DESCRIBE` and `SHOW COLUMNS`.

## Cause and repair

By AL1's reading: one seat could rewrite the unknown-table text into Spark's class, `to_py_err` in
`crates/repark-python/src/lib.rs`, which already rewrites DataFusion's unknown-function text into
`[UNRESOLVED_ROUTINE]`. Not built. The tests that pin today's text and its missing condition move with it (AL1 names
`iceberg/test_ice_views_6_temp_errors.py`, `iceberg/test_ice_views_3_alter.py`, `iceberg/test_iceberg_load_path.py`,
`writes/test_dml_c_truncate.py`). Proof: the 16 forms answer Spark's class where Spark names one.

Up: [map.md](map.md).
