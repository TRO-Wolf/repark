# COLUMN-DEFAULT-CREATE-TABLE-1 — `CREATE TABLE … USING parquet` with a column `DEFAULT` refuses where Spark stores the default

**Rating: proposed S3 (the records agent's proposal for the orchestrator; the hand-back rates nothing; not rated by
the owner).** A refusal by name of a statement Spark answers, with no wrong answer. The Iceberg form refuses on both
engines by the same name.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** unit NG1 while building pins on the branch of #1736
(`handback/ng1.md` in the orchestrator's plan folder, "What is left"), which recorded a parse error with no statement
text. **Measured:** on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2
live at its default settings. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

| statement | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `CREATE TABLE cd_pq (id INT, v INT DEFAULT 5) USING parquet`, then `INSERT INTO cd_pq (id) VALUES (1)` and `SELECT * FROM cd_pq` | stores and reads `(1, 5)` | refuses the CREATE: `[UNSUPPORTED_FEATURE.TABLE_OPERATION] … Table spark_catalog.default.cd_pq does not support column default value` |
| `CREATE TABLE hc.db.cd_ice (id INT, v INT DEFAULT 5) USING iceberg` (Hadoop catalog) | `[UNSUPPORTED_FEATURE.TABLE_OPERATION] … does not support column default value` | the same class and text |

The hand-back's "parse error" is not what `staging` answers today: the refusal is named. Whether NG1 met another
spelling is not known; the hand-back gives no statement.

## Repair

On a Parquet table, store the default as Spark does and fill it on an insert that omits the column; keep the Iceberg
refusal, which equals Spark's. Proof: rows stored and read back by Spark, both ANSI modes.

## Related records

- [night-report-2026-09-21-27-grok2.md](../night-report-2026-09-21-27-grok2.md) (line 696): three `DEFAULT` cells died at `CREATE TABLE`
  with no condition on an older build; today the condition is named.

Up: [map.md](map.md).
