# SPARK-RAISES-REPARK-ANSWERS-1 — nine statements RePark answers where Spark raises

**Rating: S3 (owner, 2026-12-18), the group.** No statement here has an answer on Spark to differ from; an INSERT
through one commits where Spark's is refused.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by read-only `claude-haiku-5-5` runs on Spark 4.1.2; the orchestrator reran the five marked
with a star.

**Status:** filed, not dispatched.

## Finding

| Statement | Spark 4.1.2 | RePark |
|---|---|---|
| `nth_value(a, 0) OVER (ORDER BY id)` *, and with `-1` | raises `DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE` | NULL in every row |
| `next_day(d, 'XYZ')` * | raises `ILLEGAL_DAY_OF_WEEK` | NULL |
| `SELECT k FROM t LIMIT NULL` * | raises `INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE` | every row |
| `d & 1` over a DECIMAL or a DOUBLE * | raises `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` | 1 |
| `least(a, '2')` with an INT `a` * | raises `DATATYPE_MISMATCH.DATA_DIFF_TYPES` | 2 |
| a `QUALIFY` clause | refuses | answers |
| `count(DISTINCT v) OVER (...)` | refuses | answered; refuses by Spark's class since #1742 (2026-12-29), but `F.count_distinct(v).over(w)` answers `count(v)` |
| a named window extended with a frame, `OVER (w ROWS ...)` | refuses | answers |
| a window function in ORDER BY | refuses | answers |

Related: [SET-COMPARISON-ANY-1](../set-comparison-any-1-card-2026-11-10.md) (`= ANY`, `> ALL`, `< SOME` with a subquery, S3) is
the same kind and has its own card.

Up: [map.md](map.md).
