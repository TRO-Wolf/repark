# Card SPARK-DOOR-PARAMETERIZED-SQL-1: parameterized SQL fails on the Spark door where Spark answers

**Date:** 2026-11-10. **Filed by:** the records clerk (`claude-haiku-5-5`), from the PREPARE evaluation of 2026-11-10 (card SPARK-DOOR-PREPARE-1).

**Severity:** S3. The door fails where Spark answers, with no wrong answer.

**Clause:** `EXECUTE IMMEDIATE`, with and without `USING`, and `ReparkSession.sql(query, args=...)` with named (`:v`, dict) and positional (`?`, list) parameters. Both work on Spark 4.1.2 and fail on the Spark door.

**Measured (2026-11-10 by the frontier planning agent; Spark 4.1.2 against RePark head, and 1.5.6 equal on all nine cells):**

| cell | Spark 4.1.2 | RePark head = 1.5.6 |
|---|---|---|
| `EXECUTE IMMEDIATE 'SELECT 1 AS x'` | `[[1]]` | error: "Prepared statement 'immediate' does not exist" |
| `EXECUTE IMMEDIATE 'SELECT ? + 1 AS x' USING 5` | `[[6]]` | error: "Execute statement with USING is not supported" |
| `sql("SELECT :v + 1 AS x", args={"v": 5})` | `[[6]]` | `TypeError: sql() got an unexpected keyword argument 'args'` |
| `sql("SELECT ? + 1 AS x", args=[5])` | `[[6]]` | `TypeError: sql() got an unexpected keyword argument 'args'` |

**Why:** `EXECUTE IMMEDIATE` is misread as a prepared statement named "immediate", so the door looks up a statement that was never prepared. The `sql()` keyword is not in the Spark-door signature at all.

**Status:** filed 2026-11-10, S3, not dispatched.

**Close:** each clause answers as Spark does, or an owner ruling declines it.

## Append (2026-12-31): `args=` still raises `TypeError`

Measured by the records agent (`claude-opus-5-5`) on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live; raw outputs are outside the tree. The review of #1745 at `b2880fcad` (`review/1745-b2880fcad.md` in the orchestrator's plan folder, "Known points")
and unit WD6 (`handback/wd6.md`, section 11, item 3) met it on both wheels.

- `spark.sql("SELECT :v + 1 AS x", args={"v": 5})` and `spark.sql("SELECT ? + 1 AS x", args=[5])`: `staging`
  `b305724ef` raises `TypeError: ReparkSession.sql() got an unexpected keyword argument 'args'`; Spark 4.1.2 at its
  default settings answers `[(6,)]` to each.
- A note on the reference: in a Spark session with the Iceberg 1.11.0 runtime's session extensions both calls raise
  `[UNBOUND_SQL_PARAMETER]` on Spark itself (measured the same day), so this card's reference comes from a session
  without them.
