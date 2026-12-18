# TABLESAMPLE-DROP-1 — `TABLESAMPLE` is dropped in silence

**Rating: S0 (owner, 2026-12-18).** The owner also said yes to refusing the clause, a refusal where Spark answers.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by two read-only `claude-haiku-5-5` runs and once by the orchestrator, on Spark 4.1.2 with
Iceberg 1.11.0; Spark read every stored table.

**Status:** in the containment unit CONT1, not merged. v1.5.11 and main have the defect.

**Status 2026-12-18, evening:** contained by #1625 (unit CONT1). Every `TABLESAMPLE` is refused at each place a
statement or an expression string enters planning, on both doors; a refused write changes nothing. `DataFrame.sample`
is unchanged.

## Finding

Over `t(k)` holding 1, 2 and 3:

| Statement | Spark 4.1.2 | RePark |
|---|---|---|
| `SELECT count(*) FROM t TABLESAMPLE (0 PERCENT)` | 0 | 3 |
| `SELECT count(*) FROM t TABLESAMPLE (1 ROWS)` | 1 | 3 |
| `SELECT count(*) FROM (SELECT k FROM t) TABLESAMPLE (0 PERCENT)` | 0 | 3 |
| `INSERT INTO t2 SELECT k FROM t TABLESAMPLE (1 ROWS)` | stores one row | stores three rows |
| `CREATE TABLE t3 USING iceberg AS SELECT k FROM t TABLESAMPLE (0 PERCENT)` | stores no row | stores three rows |

`TABLESAMPLE (100 PERCENT)` equals Spark, and the form with a table alias is refused. Today's route has no code
that reads the clause: it is parsed and never planned.

Related: [GROUP-BY-MODIFIER-DROP-1](group-by-modifier-drop-1-card-2026-12-18.md), the same class.

Up: [map.md](map.md).
