# ANSI-BOOLEAN-GUARD-RAISE-1 — under ANSI, a boolean guard does not keep the guarded expression from raising

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** An error where Spark answers. No wrong
value: the statement fails by name.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit OPT1 (one
cell); widened by the orchestrator. **Measured:** 2026-12-24 on a wheel of `staging` before #1714 (the product code of
`70c52241f`) and on Spark 4.1.2 live, `spark.sql.ansi.enabled=true`, over a Parquet file and over rows built in the session; both gave the
same results.

**Status:** filed, not dispatched. By the rule of 6 December the route that runs on DataFusion takes only fixes
for wrong writes and lost data, so this belongs to the own analyzer's list.

## Finding

Spark evaluates `a AND b`, `a OR b`, `CASE` and `IF` from the left and stops when the result is known, so a guard
keeps the row from reaching the expression that would raise. RePark evaluates both sides of a boolean result
before it combines them. The column `i` holds 0, eight other integers and a NULL.

| Statement | Spark 4.1.2 | RePark |
|---|---|---|
| `SELECT count(*) FROM t WHERE i <> 0 AND 1000 / i > 5` | 5 | **`DIVIDE_BY_ZERO`** |
| `... WHERE i = 0 OR 1000 / i > 5` | 6 | **`DIVIDE_BY_ZERO`** |
| `... WHERE CASE WHEN i <> 0 THEN 1000 / i > 5 ELSE false END` | 5 | **`DIVIDE_BY_ZERO`** |
| `... WHERE IF(i <> 0, 1000 / i > 5, false)` | 5 | **`DIVIDE_BY_ZERO`** |
| `SELECT count(*) FROM (SELECT i <> 0 AND 1000 / i > 5 AS p FROM t) x WHERE p` | 5 | **`DIVIDE_BY_ZERO`** |
| `... WHERE i < 150 AND CAST(i + 2147483500 AS INT) > 0` | 4 | **`ARITHMETIC_OVERFLOW`** |
| `... WHERE 1000 / i > 5 AND i <> 0` (the divide first) | `DIVIDE_BY_ZERO` | `DIVIDE_BY_ZERO` |
| `SELECT sum(CASE WHEN i <> 0 THEN 1000 / i END) FROM t`; the same with `IF`; `coalesce(...)`; `1000 / nullif(i, 0)` | answer | the same answer |

A `CASE` or `IF` whose result is a number is right; the ones whose result is a boolean are not.

Related, not the same: FILTER-PROJECTION-SWAP-RAISE-1 (a Parquet read raises from a row its `WHERE` removes; that
one is right over rows built in the session, this one is not). `1000 div i` fails to parse: that is LIT-SQL-26.

Up: [map.md](map.md).
