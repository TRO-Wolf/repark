# Card COLLECT-SESSION-WALL-1: `collect()` of a `TIMESTAMP` gives the session-zone wall, where PySpark gives the Python process's local wall

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), under the owner's twin rule of 2026-11-29, clause (d), verbatim: "The twin's wrong answer is on a card before merge, S1 if it is a silent wrong write."

**Status:** filed 2026-11-29, not dispatched.

**Rating:** the owner's to give (asked 2026-11-29). No severity is written on this card.

## Divergence

PySpark 4.1.2 turns a collected `TIMESTAMP` into a Python `datetime` in the Python process's local zone. RePark's `TimestampType.fromInternal` uses the session zone instead, by design. The parity registry ([docs/spark-sql-iceberg-parity.md](../../../../docs/spark-sql-iceberg-parity.md)) records the design in TZ-7 ("`TimestampType.toInternal`/`fromInternal` use the session zone (Q12), not the host") and in TY-TIMESTAMP-LTZ ("`collect()` in a non-UTC session answers the session-zone wall (TZ-7 Q12)").

The collected wall therefore differs whenever the session zone and the Python process's local zone differ.

## Display only

Under `CAST(… AS STRING)`, `typeof` and `unix_micros`, RePark equals Spark. Every CTAS, `INSERT` and `INSERT OVERWRITE` of the measured cells reads back on Spark equal to Spark's table.

## Where it was seen (2026-11-29)

The narrow re-check of DATETIME-PATTERN-PARSE-1 (#1448), after it merged main `3f5cab6b2`, ran 14 `SELECT` cells in UTC sessions: `to_timestamp('2024-06-15 12:34:56.5', 'yyyy-MM-dd HH:mm:ss.SSSSSS')` alone, under `GROUP BY 1`, `GROUP BY` the value, `HAVING`, `ROLLUP` and `GROUPING SETS`. The PR's answer equals main's answer for the twin text `'2024-06-15 12:34:56.500000'`, so under the twin rule these cells are card lines on #1448, carried by this card. [GROUPBY-CONST-EMPTY-1's card](../groupby-const-empty-1-card-2026-11-29.md) (#1451, merged 2026-11-29) also lists this divergence as out of scope.

## Not measured

Other doors (`toPandas`, `toArrow`, `toLocalIterator`) and `TIMESTAMP_NTZ` columns.
