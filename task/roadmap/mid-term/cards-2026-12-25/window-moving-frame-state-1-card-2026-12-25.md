# WINDOW-MOVING-FRAME-STATE-1 — a moving frame's running state is not its rows: residue, NaN, infinity and stale values, stored by INSERT

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A window aggregate over a frame that moves
answers a wrong value with no error after an extreme value, a NaN or an infinity has passed through the frame,
over equal values, and when every value of the frame has left. INSERT and CTAS store it. The published 1.5.13
has it: all 3,618 cells of its Spark door are identical in every value; its native door was not run.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1719 and measuring unit MV0. **Measured:** 2026-12-25 by MV0 on the third candidate's product code, on its
release build, on the 1.5.13 from PyPI and on the wheel of #1719, against Spark 4.1.2 live; two totals recounted
by the orchestrator. Raw outputs are outside the tree, in the orchestrator's plan folder (`results/mv0`,
`results/moving-variance-drift`).

**Status:** open. The repair is decided and is built after #1719 has merged, since it extends that evaluator.
This card takes over what WINDOW-FRAME-NAN-SLIDING-1 leaves open after #1719, the first two rows of
WINDOW-FRAME-OTHER-CAUSES-1 and the rounding cause that card names last. The parity register's entry
WIN-SLIDE-FLOAT-1 of 4 September named the cause on one fixture; this is its measured reach.

## Finding

Over a frame that moves, an aggregate that can take a row away is evaluated by adding the rows that enter and
taking away the rows that leave. Spark computes each frame from its rows. 6,480 cells were run: a function, an
input type (DOUBLE, FLOAT, two decimals, BIGINT, INT), one of eight moving frames or a running total, with and
without a filter, over eleven data sets. On the Spark door's SQL, 1,355 of 2,256 answered moving-frame cells
hold a row that is not Spark's, and 1,099 hold a row that differs by more than 1e-9. The 1.5.13 answers alike.

| Functions | Cause | Example |
|---|---|---|
| `sum` and `avg` of floats, `avg` of BIGINT | a large value has left the frame | 3.409999966621399 where Spark answers 3.41 |
| the same, the variance family, `regr_*` | a NaN or an infinity has left; a sum has overflowed | NaN, or infinity, on every later row |
| the variance family, `regr_*`, every input type | equal values in the frame | 2.5e-13, −2.1e-12 or NaN where Spark answers 0.0 |
| the same | a large value has left | 127.98555001330367 where Spark answers 0.0 |
| the same | rows taken away over a long partition | 7.4e-7 relative at row 901,177 of a million |
| `min`, `max`, `bit_xor` | every value of the frame has left | an old value, or 0, where Spark answers NULL |

Exact today: the counts, the boolean aggregates, `bit_and`, `bit_or`, the covariances, and sums of integers and
decimals. Stored: three statements as INSERT … SELECT and as CTAS, read back by Spark from the same files, hold
246 rows that should be 0.0, 346 wrong rows after a large value (17 of them NaN) and 346 NaN rows after a NaN.

## The price of each cure

On release builds built by GitHub, 12 pairs of runs, processor seconds against today's path.

| Rows a frame | each frame from its rows, `sum` | each frame from its rows, variance |
|---:|---:|---:|
| 5 | 1.03 | 1.12 |
| 20 | 1.02 | 1.31 |
| 100 | 1.11 (1.19 in user seconds) | 1.41 |
| 200 | 1.30 | 3.64 |
| 2,000 | 4.41 | 27.0 |
| 10,000 | 17.4 | 124.7 |

The variance column was measured with `covar_pop(x, x)`, which is computed from its rows today, as a stand-in. It
makes two divisions a row where Spark's variance makes one, so it is an upper bound. The `sum` column was
measured with `try_sum`. The cells at 100 rows were timed while the kernel was compacting memory. Computing each frame from its rows with
Spark's own formulas gives Spark's bits in a model that reproduces today's build bit for bit; with DataFusion's
accumulators it gives 52 % to 94 % of them. A running state that starts afresh (when a value that is not finite
or far larger than the rest leaves, when the state is not finite, when no value is left) leaves no NaN, wrong
sign or stale value in that model and agrees with Spark to 1e-9, to 1e-12 for `sum` and `avg`; it does not bound
the drift over a long partition by itself. The evaluator of #1719 restarts for its own frames when no value is
left, when a NaN or an infinity leaves and when its state is not finite, but not when a value far larger than the
rest leaves. Its third review measured its restarts at 1.08 to 1.12 of today's path.

**What #1719 changes for this class.** Its restart moves which rows the residue hits. At its third review, in six
cells over a partition of 120,000 rows, 143,248 rows for each door and ANSI mode moved onto Spark's answer and 36
moved off it; all 36 are wrong on `staging` too. In one cell, an outer `sum` over inner sums of 1e16 scale, 1,840
rows moved onto Spark's answer and 6 moved off it that `staging` had right. The orchestrator accepted these rows on
25 December: they are rows of this card's class, and its repair replaces the state they come from.

## Decision

By the orchestrator, 2026-12-25, as the fix of wrong stored data within the 3 % an agent may trade: the running
state that starts afresh, for all of these functions and on both doors, and Spark's digits wherever they measure
within 3 % (`sum` and `avg` over frames up to about 20 rows). The bar: no NaN, wrong sign or stale value where
Spark has none; 1e-9 in every row, a partition of a million rows included; the window benchmark's moving cells
within 3 %. Spark's digits in every frame cost more than 3 % on the reference workload's two float cells
(11 % to 19 % at 100 rows), so that part is the owner's; the orchestrator recommends against it.

Beside it, at no measured cost: `corr` raises DIVIDE_BY_ZERO under ANSI where Spark does.

Up: [map.md](map.md).
