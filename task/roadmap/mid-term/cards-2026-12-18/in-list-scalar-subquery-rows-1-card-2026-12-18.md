# IN-LIST-SCALAR-SUBQUERY-ROWS-1 — a scalar subquery of more than one row inside an `IN` list answers, and writes commit

**Rating: S0 (owner, 2026-12-18).** Rated S3 as a read earlier the same day; the owner raised it when the writes
were measured.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** the read on 2026-12-16 by the reviewer of engine unit S3-SCALAR
(`claude-opus-5-5`); the four writes on 2026-12-18 by a builder of unit CONT1 (`claude-opus-5-5`), on Spark 4.1.2
with Iceberg 1.11.0, on the product of main `f00825b63` and on #1625's head. Spark read every stored table.

**Status:** Contained on main by [#1630](https://github.com/TRO-Wolf/repark/pull/1630) on 2026-12-19. See [release state](../../../../STATUS.md#release-state) for availability.

## Finding before #1630

`x NOT IN ((SELECT y FROM u))`: the inner parentheses make a scalar subquery. When it returns two rows, Spark
raises `SCALAR_SUBQUERY_TOO_MANY_ROWS`. RePark treats the one-item list as `NOT IN (subquery)` and answers.

With `t` = (1,1), (2,2), (3,3) and `u.y` = 1, 2:

| Statement | Spark | RePark |
|---|---|---|
| `SELECT x FROM t WHERE x NOT IN ((SELECT y FROM u))` | raises | answers 3 |
| `INSERT INTO t2 SELECT * FROM t WHERE ...` | raises, `t2` stays empty | commits (3,3) |
| `CREATE TABLE t3 AS SELECT * FROM t WHERE ...` | raises, no table | creates `t3` with (3,3) |
| `DELETE FROM t WHERE ...`, `UPDATE t SET x = 0 WHERE ...` | raises | refused by the older subquery refusal, nothing changed |

Outside the original measurement were INSERT OVERWRITE, a MERGE source, the DataFrame writers, the positive `IN ((...))`.

Up: [map.md](map.md).
