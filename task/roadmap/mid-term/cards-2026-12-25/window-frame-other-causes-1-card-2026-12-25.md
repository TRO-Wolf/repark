# WINDOW-FRAME-OTHER-CAUSES-1 — six smaller causes by which a window aggregate differs from Spark, and the variance of a single NaN

**Rating: proposed S2 for each cause (the orchestrator; not yet rated by the owner).** Each is a wrong value with
no error, in a narrow shape: a frame of only NULLs after frames with values, a NaN, an empty frame, or an
aggregate that collects. The owner rated the wider defect of the same sweep, WINDOW-RANGE-NULL-ROW-1, S2. RG0
rated each of these S1, as a silent wrong value; which of the two it is, is the owner's to say. The
published 1.5.13 has them.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit RG0 (its
causes O3 to O8) and the lane of the window repair (#1719). **Measured:** 2026-12-24 on the third candidate
against Spark 4.1.2 live: 1,295 cells on the Spark door and 1,215 on the native door (window functions by frames
by orderings), of which 993 could be
compared on the Spark door and 699 on the native door. Raw outputs are outside the tree, in the orchestrator's
plan folder (`results/rg0`). No stored row was measured for any of them.

**Status:** open, not dispatched. The two large causes of the same sweep have their own cards:
WINDOW-RANGE-NULL-ROW-1 (rows of an earlier frame kept after an empty frame; its repair is #1719, open) and
WINDOW-FRAME-NAN-SLIDING-1. `min` over a frame of only NULLs is shape 1 of WINDOW-FRAME-FOLLOWING-1.

## The causes

Cells of RG0's sweep that differ from Spark for each cause, on the Spark door and on the native door:

| Cause | Smallest statement and answers | Spark door | native door |
|---|---|---|---|
| `bit_xor` answers 0 over a frame of only NULLs that follows frames with values | Spark 5, 5, NULL, 7; RePark 5, 5, 0, 7 | 24 | 21 |
| The variance family turns NaN for the rest of the partition once a frame's count has gone back to zero | `var_pop(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)` over 1.0, NULL, NULL, 2.0, 4.0: Spark 0, 0, NULL, 0, 1; RePark 0, 0, NULL, 0, NaN | 5 | 3 |
| `corr` answers NULL where Spark answers NaN; also without a window | `corr(x, y)` over (NaN, 1), (2, 3), (4, 4): Spark NaN, RePark NULL | 4 | 4 |
| `array_agg` keeps NULL elements, where Spark's `collect_list` drops them; also without a window | over 1, NULL, 2: Spark [1, 2], RePark [1, NULL, 2] | 11 | 11 |
| An empty frame answers NULL where Spark answers an empty array | `collect_list(x) OVER (… RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)`, first row: Spark [], RePark NULL | 2 | not counted |
| An empty frame answers NULL where Spark answers 0, on the native door only | `regr_count(y, x) OVER (ORDER BY i RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)` over i = 1, 10, 11: Spark 0, 0, 1; RePark NULL, NULL, 1 | 0 | 4 |

One more is not a window cause, and this card holds it until it is dispatched: `var_pop` and `stddev_pop` of a
single NaN answer 0.0 where Spark answers NaN, with GROUP BY and in a window (`SELECT var_pop(x) FROM VALUES
(NaN)`). By RG0's reading, the population form answers 0.0 for a count of one before it looks at the value. RG0
rates it S1; its window cells are counted among the NaN cells of WINDOW-FRAME-NAN-SLIDING-1.

The lane of #1719 found a seventh, which RG0's comparison did not separate because it allowed for rounding. The
variance and the regression functions keep rounding from rows that have left a moving frame: where Spark answers
0.0 they answer about 2e-7, and where Spark answers NULL for a variance of zero they answer a finite slope. Its
control of 48 cells showed it in all 48 on the candidate. Spark computes each frame from its rows. The cure is the
per-row re-scan for those functions, which RG0 measured at 1.13 times the time at 100 rows a frame, 1.50 at 1,000
and 5.6 at 10,000; a trade above 3 % is the owner's.

## Beside the wrong values

- RePark answers where Spark refuses: `median` over a frame, an aggregate with FILTER and OVER, and a GROUPS
  frame. `count(DISTINCT x) OVER` answered too, and after #1719 so did three `sum(DISTINCT x)` cells over a DOUBLE
  that failed before with an execution error that names no refusal. A DISTINCT window's answer is not always right:
  over a frame that rows leave, `sum(DISTINCT x)` over integers, `min(DISTINCT x)`, `percentile_cont(DISTINCT x, p)`,
  two-argument `count(DISTINCT …)` and `max(DISTINCT x) FILTER (…)` answer wrong values, and so do plain `max` and
  `min` with FILTER (#1742 and its review, 2026-12-29 and 30). Since #1742 the Spark door refuses every DISTINCT
  window aggregate by Spark's `DISTINCT_WINDOW_FUNCTION_UNSUPPORTED` through SQL, `F.expr`, `selectExpr` and the
  DataFrame API's `over()`, and the native door refuses the wrong DISTINCT pairs by name; no unit repairs them
  (#1733's guard leaves DISTINCT out). `F.count_distinct(c).over(w)` and `F.expr("sum(DISTINCT v)").over(w)`
  refuse and write nothing; `F.collect_set(c).over(w)` answers Spark's set; the `F.expr` text
  `array_agg(DISTINCT v) IGNORE NULLS` under `over()` answers a set where Spark refuses.
- RePark refuses 26 function expressions with OVER where Spark answers, most of them as an unresolved routine:
  `variance`, `std`, `every`, `any`, `some`, `first`, `last`, `max_by` and others.

## Repair

The first two rows and the rounding cause named last are taken over by WINDOW-MOVING-FRAME-STATE-1, which
measured them over every moving frame and prices the cures; its numbers replace the three ratios above. The
other rows are not designed. The first two rows are one fault in two accumulators (the state is not reset when the last valued
row leaves the frame); #1719's evaluator resets it for the frames it takes over.

Up: [map.md](map.md).
