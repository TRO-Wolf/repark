# UNALIASED-CAST-NAME-1 — today's route names unaliased expressions unlike Spark; the new engine names them as Spark does

**Rating: not rated.** The names are user-visible on today's route. Run `audit-repark-parity` on them before any fix.

**Date:** 2026-12-15, measured on live Spark 2026-12-16. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** NS1's independent checks (#1611) and step 0 of B1c-1, the row comparison.

## Findings

1. **Unaliased expressions.** Today's route names a plain unaliased `CAST(id AS BIGINT)` by its qualified column
   (`<catalog>.<namespace>.<table>.id`) unless the query ends in `ORDER BY`, and names `coalesce(id, 0)` and `upper(s)`
   as `coalesce(<qualified id>,Int64(0))` and `upper(<qualified s>)`. The new engine names them `id`, `coalesce(id, 0)`
   and `upper(s)`. On 10 statements without a nanosecond value (an unaliased cast, `coalesce`, `upper`, `count(*)`, an
   unnamed `VALUES`), the engine's name equals live Spark 4.1.2's in 10 of 10, and today's route's in 0 of 10.
2. **Unnamed `VALUES`.** Today's route names the columns `column1`, `column2`; Spark and the engine name them `col1`,
   `col2`. Today's route makes literal columns nullable where the engine, following Spark's inline-table rule, makes
   them not null. `SELECT col1 FROM VALUES (CAST(1 AS BIGINT)), (NULL)` is refused by today's route
   (`UNRESOLVED_COLUMN`) and binds in the engine.
3. **`count(*)`.** Today's route names it `count(*)`; Spark and the engine name it `count(1)`. Over a nanosecond table
   the shadow's output rule (NS1) holds 57 such statements as not yet for the name alone.

The shadow's `O` line carries today's output name since B1c-1, so the row comparison sees these differences.

Up: [map.md](map.md).
