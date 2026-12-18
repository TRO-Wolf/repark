# Card SQL-FUNC-COLUMN-NAME-1: on the SQL door, a function's output column is named with fully qualified arguments, and CTAS stores that name

**Date:** 2026-11-30. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-30, verbatim: "Card the stored column names, S2."

**Status:** filed, not dispatched.

**Rating:** S2 (the owner, 2026-11-30). The owner's words, verbatim, the last sentence of item 6:

> Card the stored column names, S2.

**Wider, 2026-12-18:** the same holds for operators. `CREATE TABLE y USING iceberg AS SELECT k % 2, v FROM u`
stores the first column under RePark's own name for the expression where Spark stores `(k % 2)` (measured
2026-12-17 by the reviewer of #1620 and by the orchestrator, on main `1d873bf69`).

## Divergence

On the SQL door, RePark names a function's output column with the fully qualified names of its arguments, where Spark names it with the arguments as written. A `CTAS` stores that name in the Iceberg schema, so a table created on main carries a column name that Spark's own `CTAS` does not produce.

## Measured

Measured 2026-11-30 on main and Spark 4.1.2, during NVL-TYPE-COERCION-2's design sketch.

- **SQL door:** main names `nvl(a, b)` as `nvl(datafusion.public.src.a,datafusion.public.src.b)`, the same shape as its `coalesce(…)`. A CTAS stores that name in the Iceberg schema; read back on Spark, the column is `nvl(datafusion.public.src.a,datafusion.public.src.b)` where Spark's own CTAS stores `nvl(a, b)`.
- **`F.expr`:** main names the raw text (`NVL(a, b)`, `concat(nvl(a, b), '|')`).
- **`selectExpr`:** main names `ifnull(a, b)` as `nvl(a,b)`.
- **Typed doors:** `F.nvl` and `F.ifnull` name `coalesce(a, b)`.
- **Spark:** names `nvl(a, b)`, `ifnull(a, b)` and `concat(nvl(a, b), |)` on every door.

## Scope

General. It hits `coalesce` and other functions alike. It is not NVL-TYPE-COERCION-2's unit.

## Not measured

Functions beyond `nvl`, `ifnull` and `coalesce`. `INSERT`: the target's column names win there.
