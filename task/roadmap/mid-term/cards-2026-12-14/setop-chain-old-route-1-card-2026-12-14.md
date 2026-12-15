# SETOP-CHAIN-OLD-ROUTE-1 — two set-operation chains where today's route answers unlike Spark

**Rating: not rated.** These are user-visible answers on today's route, found outside BERR1. Run
`audit-repark-parity` on them before any fix.

**Date:** 2026-12-14. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** BERR1's independent check, which ran each of its probe statements on Spark 4.1.2 at default settings
(ANSI on), on today's route and through the bridged plan.

## Findings

1. **`SELECT k FROM l INTERSECT ALL SELECT k FROM l INTERSECT SELECT k FROM r INTERSECT ALL SELECT k FROM l
   INTERSECT SELECT k FROM r`:** Spark answers `2, 3, NULL`. Today's route and the bridged plan both answer
   `2, 2, 3, NULL`.
2. **`SELECT v FROM l UNION ALL SELECT k FROM r UNION ALL SELECT 'q'`** (a string column, an int column and a string
   literal): Spark raises `CAST_INVALID_INPUT`; today's route answers rows. Corpus statement 740 is another case:
   Spark and the bridged plan raise `CAST_INVALID_INPUT`, and today's route answers rows.
3. **Not rated, for the record:** today's route refuses a three-input union of structs whose field names differ with
   `INCOMPATIBLE_COLUMN_TYPE`, where Spark answers.

Up: [map.md](map.md).
