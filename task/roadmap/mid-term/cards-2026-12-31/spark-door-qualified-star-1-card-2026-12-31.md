# SPARK-DOOR-QUALIFIED-STAR-1 — qualified stars that Spark resolves refuse with `Invalid qualifier`, and other qualified names after joins

**Rating: proposed S2 (the review's rating for F6; proposed for the orchestrator, not yet rated by the owner).** A
refusal of ordinary statements Spark answers, with no wrong answer.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30, with the item `SELECT t.*, a + 1` of the review of #1744. **Found by:** the review
of #1740 at `78bb1b016`, finding F6 and section 9 (`review/1740-78bb1b016.md` in the orchestrator's plan folder), and
the review of #1744 at `8973fac78`, section 1, "Older than this pull request" (`review/1744-8973fac78.md`). The corpus
holds it as candidate D10 (`docs/corpus/names-rule-2026-11-03.md`, line 154); no card does. **Measured:** by the
reviews on their base and head wheels; again on 2026-12-31 by the records agent on the CI wheel of `staging`
`b305724ef`, against Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A frame `fa` of `(p INT, q INT)` = `(1, 2)`, registered as the temporary view `qv`, on 2026-12-31:

| statement | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `fa.alias("a").selectExpr("a.*")` | `(1, 2)` | `Error during planning: Invalid qualifier a` |
| `fa.alias("a").select(F.expr("a.*"))` | `(1, 2)` | `ParseException: … Expected: ), found: .` |
| `fa.alias("a").select(F.struct("a.*"))` | `(Row(p=1, q=2))` | `Schema error: No field named "a.*". Did you mean 'a.p'?` |
| `SELECT qv.* FROM qv` | `(1, 2)` | `Error during planning: Invalid qualifier qv` |
| `SELECT qv.*, p + 1 FROM qv` (the #1744 review's form) | `(1, 2, 2)` | the same refusal |

The #1740 review's F6 adds, refused on both its wheels where Spark resolves, 12 cells a statement: a three-deep
self-join (`No field named b.x`, 96 cells), `alias("q").select("q.k", "q.x").filter(F.col("q.x") > 1)` (48 + 12),
a filter on a column a select dropped (84), `join(other, [Column, Column], "inner")` (48), `filter(udf(…))` (36),
`spark.sql(q, df=frame)` (36), `cube`/`rollup`/`pivot` on qualified columns, and `fillna` and `select("*")` after a
duplicate-name join (`AMBIGUOUS_REFERENCE`). Those rows were not run again today.

## Repair

Resolve `<qualifier>.*` in `selectExpr`, `F.expr`, `F.struct` and SQL as Spark does; the other rows are a second
step, one card or several.

## Related records

- JOIN-AGG-QUALIFIED-COLUMN-1 (this folder): `No field named b.id` in an aggregate after an alias join.
- [SPARK-DOOR-PARAMETERIZED-SQL-1](../spark-door-parameterized-sql-1-card-2026-11-10.md) covers `args=`, not `df=`.

Up: [map.md](map.md).
