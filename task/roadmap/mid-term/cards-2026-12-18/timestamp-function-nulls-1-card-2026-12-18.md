# TIMESTAMP-FUNCTION-NULLS-1 — two timestamp functions answer NULL where Spark has a value

**Rating: not rated.**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by a read-only `claude-haiku-5-5` run that sampled Spark-door scoreboard cells with no card,
on Spark 4.1.2 with Iceberg 1.11.0, with ANSI off.

**Status:** filed, not dispatched.

## Finding

- `SELECT try_make_timestamp_ntz(9999, 1, 1, 0, 0, 0)`: Spark answers `9999-01-01 00:00:00`; RePark answers NULL. A
  `CREATE TABLE AS SELECT` stores the NULL.
- With `spark.sql.legacy.timeParserPolicy` set to `LEGACY`,
  `to_timestamp('2024-01-01 21:00:01 trailing', 'yyyy-MM-dd HH:mm:ss')`: Spark parses the leading part and answers
  the timestamp; RePark answers NULL. A `CREATE TABLE AS SELECT` stores the NULL.

Up: [map.md](map.md).
