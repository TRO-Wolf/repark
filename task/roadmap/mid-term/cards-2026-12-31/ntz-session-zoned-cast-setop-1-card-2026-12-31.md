# NTZ-SESSION-ZONED-CAST-SETOP-1 — in a session built with `TIMESTAMP_NTZ`, a zoned column cast to `TIMESTAMP` beside a DATE in EXCEPT ALL answers another type than Spark

**Rating: proposed S2 (the closing round of #1716's proposal; proposed for the orchestrator, not yet rated by the
owner).** A wrong type, silent, in a session built with a non-default setting; in other zones and cells of the
review's grid the rows differ too.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the closing round of
#1716. **Found by:** the review of #1716 at `146db4427`, finding R6 and section 5 (`review/1716-146db4427.md` in the
orchestrator's plan folder), cause O4 of the class report (`review/fx2a-1716-class.md`, section 8). **Measured:** by
the review on `staging` `7510a01e2` (which refused the cell) and the head of #1716; again on 2026-12-31 by the records
agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A Parquet file with `ts_us` (`timestamp[us, tz=UTC]`: 2024-03-10 05:00, 2024-03-10 06:59:59.25, 1970-01-01 00:00 and
2024-03-09 18:30, all UTC) and a DATE `d`; session built with `spark.sql.timestampType=TIMESTAMP_NTZ` (Spark: set at
run time, which Spark answers alike), zone Asia/Kolkata, ANSI off:

```sql
SELECT CAST(ts_us AS TIMESTAMP) AS v FROM z26 EXCEPT ALL SELECT d AS v FROM z26
```

| | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| type | `timestamp_ntz` | `timestamp` |
| rows as printed | `1970-01-01 05:30:00`, `2024-03-10 10:30:00`, `2024-03-10 12:29:59.25` | the same three, as instants |
| the cast alone, type | `timestamp_ntz` | `timestamp_ntz` |

The review counts 64 cells of its grid (`ts_us`, `ts_ms`, `ts_s`, `ts_ny` × EXCEPT ALL and INTERSECT ALL × ANSI on and
off × four zones) that answer other rows than Spark. Four families are pinned as named differences in
`python/repark/tests/timestamps/test_date_timestamp_class_1_named.py`.

## Repair

In a session whose timestamp type is NTZ, type the set operation's column as `TIMESTAMP_NTZ` and take each instant's
wall in the session zone, as the cast alone already does. Proof: the grid's 64 cells against Spark, and a CTAS of the
set operation read back by Spark.

Up: [map.md](map.md).
