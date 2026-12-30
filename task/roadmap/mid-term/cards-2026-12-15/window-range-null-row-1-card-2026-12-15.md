# WINDOW-RANGE-NULL-ROW-1 — a RANGE frame with NULLS FIRST adds the NULL-key row to every frame

**Rating: S2 (owner, 2026-12-15).** A wrong answer with no error, on today's route, in a narrow shape.

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** engine unit B1b-2b2 (#1606), which ran each window shape on Spark 4.1.2 at default settings, on today's
route and through the bridged plan. Pinned in `crates/repark-spark/src/router/shadow/bridge/tests/windows.rs` and
`window_answers.rs`.

## Finding

`... OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)`: today's route adds the value of
the row whose key is NULL to every frame. Spark answers `1 | 2.5` and `7 | 13.0`; today's route answers `1 | 9.5` and
`7 | 20.0`. The bridged plan gives today's answer, because it reaches the same DataFusion window operator.

The second shape of WINDOW-FRAME-FOLLOWING-1 (a RANGE frame over a double key) is the same family.

## Append (2026-12-24): any gap in the order key does it, and INSERT stores the value

Measured by the orchestrator (`claude-fable-5-2`) after the independent review of #1705's second head met it (its
findings F1 and F2). Builds: the wheel of the third candidate (`416f7a286`), the published 1.5.13 and `main`'s
product code (`e6f3a0eb8`); both doors; Spark 4.1.2 at its defaults. The outputs are kept outside the tree, in the
orchestrator's plan folder (`results/range-gap`).

One partition of seven rows, order key `v` = 1, 2, 10, 11, 12, 30, 31, `x = v`, no NULL anywhere:

| Statement | Spark | RePark |
|---|---|---|
| `sum(x) OVER (PARTITION BY g ORDER BY v RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)` | NULL, 1, NULL, 10, 21, NULL, 30 | NULL, 1, NULL, **11**, **22**, NULL, **52** |
| `count(x)`, the same frame | 0, 1, 0, 1, 2, 0, 1 | 0, 1, 0, **2**, **3**, 0, **4** |
| `avg(x)`, the same frame | NULL, 1, NULL, 10, 10.5, NULL, 30 | NULL, 1, NULL, **5.5**, **7.33**, NULL, **13** |
| `min(x)`, the same frame | NULL, 1, NULL, 10, 10, NULL, 30 | NULL, 1, NULL, **1**, **1**, NULL, **1** |
| `sum(x)`, `RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING` | 2, NULL, 23, 12, NULL, 31, NULL | 2, NULL, **25**, **14**, NULL, **45**, NULL |
| `max(x)`, `ORDER BY v DESC RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING` | 2, NULL, 12, 12, NULL, 31, NULL | **31**, NULL, **31**, **31**, NULL, 31, NULL |
| `sum(x)`, `ORDER BY d RANGE BETWEEN INTERVAL 7 DAYS PRECEDING AND INTERVAL 1 DAYS PRECEDING`, `d` a date with the same gaps | NULL, 1, NULL, 10, 21, NULL, 30 | NULL, 1, NULL, **11**, **22**, NULL, **52** |

Of 24 cells, 12 differ from Spark on each of the three builds. The Spark door gives the same 24 answers on all
three. The native door gives them in 23: it refuses the `INTERVAL` bounds of the last statement with an error. The
12 cells that are right: `max` on ascending data in both frames, the five aggregates over `RANGE BETWEEN 2 PRECEDING
AND CURRENT ROW`, and the five over `ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING`.

**Stored.** On the candidate's Spark door an `INSERT INTO ... SELECT` and a `CREATE TABLE ... AS SELECT` of the last
statement's sum stored 11, 22 and 52 in the rows where Spark's query answers 10, 21 and 30 (memory catalog, read
back with a `SELECT`).

**More functions.** The review measured on the wheel of `staging` `0333c31d4` (`review/1705-fix1-32a002202.md` in
the plan folder): `array_agg` keeps rows the same way, and `regr_r2` is wrong on both wheels over such a frame (why
was not traced). `collect_list` and `corr` are right there: their
accumulators cannot remove a row, so `window_rescan.rs` computes each of their frames from its rows. #1705's second
head gives both an accumulator that removes rows, and with it this defect; that is the review's F1. By the review's
reading, not measured: `count_if`, the decimal `sum` and `avg`, and the interval `avg`.

**The cause, by reading, with the lines printed.** DataFusion 54.1.0, crate `datafusion-physical-expr`,
`window/sliding_aggregate.rs`, `get_aggregate_result_inside_range`: for a frame that holds no row it returns the
default value and neither adds nor removes a row. Its caller in `window/window_expr.rs` then stores the empty frame
as the last frame. For the next frame the function removes only the rows between the two frame starts, so the rows
of the last frame that held one stay for the rest of the partition. A hand trace of those lines over the data above
gives 11, 22 and 52, the measured values.

So the first reading of this card was too narrow. In its statement the row with the NULL key comes first, the frame
of the next row is empty, and the value of the NULL-key row, 7.0, stays: six of the pin's eight answers are Spark's
plus 7.0, and the other two are the NULL-key row and the row with the empty frame. No NULL is needed. A gap in the
order key wider than the frame is enough. The card names the second shape of WINDOW-FRAME-FOLLOWING-1 as the same
family; it was not measured again here.

**Rating.** S2 is the release owner's rating of 2026-12-15, given on "a narrow shape". This measurement shows a
wrong value with no error on a default path, and stored rows. The cards of 24 December propose S1 for that class. The
owner's rating stands until the owner changes it.

**The repair.** It is a repair of wrong stored data, which `AGENTS.md` ("Who decides") gives to the agents, and the
orchestrator ordered it on 24 December as the next unit of a building seat. Two ways are open, and the unit
measures before it chooses: send every RANGE frame that lies wholly before or wholly after the current row to the
re-scan of `window_rescan.rs`, whatever the accumulator reports; or give that re-scan a path that adds and removes
rows and empties the accumulator at a frame that holds none. By reading, the first costs a pass over the frame for
each row and the second keeps one pass; neither cost is measured. The pin `DEPARTURES` in
`windows.rs` holds today's wrong answer and takes Spark's with the repair. #1705 needs the same cure for
`collect_list` and `corr` before it merges.

No session setting is known to avoid the defect. Of 66 planner and execution settings set to another value on the
candidate's wheel, 92 values in all, set one after another in one session (numeric values and one boolean were not
set back), none changed the answer of the first statement on either door. Until the repair such a frame is right
only on Spark. Frames that hold the current row and ROWS frames are right, as the controls above show.

## Repair (2026-12-24, revised 2026-12-25)

Built by the units WR1, WR2 and WR3 (`claude-opus-5-5`) in pull request #1719, against `staging` `67aea8425`. The
class and the function list are those of the measuring unit RG0 (`review/rg0-range-frame-class.md` in the plan
folder).

**What changed.** A new analyzer rule, `refilling_frame_rescan`
(`crates/repark-core/src/session/df_guards/window_rescan.rs`), seated just before `scalar_nullable`, takes a window
aggregate whose accumulator retracts, when its frame can hold rows again after holding none; `sliding_frame_rescan`
keeps its decision. That is a RANGE frame whose bounds are both PRECEDING or both FOLLOWING, the nearer one above zero
and the far one bounded. Such a window gets a new evaluator. It keeps one sliding accumulator and builds it again from
the frame's rows on new arrays from the bounded operator, at a frame that moved back, when a NaN or an infinity
leaves, and when the state is not finite after a row left in a batch that holds a value beyond the reach of a BIGINT.
When the last row with a value leaves, an aggregate whose running state is not exact starts afresh: `sum`, `avg`,
`mean` and `try_avg` over DOUBLE and FLOAT, `avg` over integers, whose state is a DOUBLE sum, the variance family,
`min` and `bit_xor` take a new state, and the frame, which then holds no value, is not read again. A filtered `max`,
whose state keeps rows without a value, is built again from the frame's rows. `count`, and `sum` over integers and
decimals, keep their state. A probe decides this once for each window expression, and again only on a thread that asks
before the first decision is kept: it gives the sliding accumulator 1E16 and 1, takes them out one at a time, and
compares what it answers then with a fresh accumulator. A state of floats keeps a residue there; an exact state does
not. A frame that holds no row answers what the aggregate answers over no rows. The FILTER mask applies to the rows
that leave as to the rows that enter. Aggregates that cannot retract keep the per-row re-scan. These answer RG0's O1
to O4 (NaN, `min`, `bit_xor`, the variance family) for frames of the class, and the residue of a cancellation that
survived a frame without values at the pull request's second head (the second review's N1).

**Why not the plain re-scan.** RG0's release-wheel timings put the per-row re-scan at 1.575 times the processor time
at 1,000 rows a frame and 5.95 times at 10,000 (`try_sum` against `sum`), above the bar of 1.10.

**The pin.** The statement pinned as `DEPARTURES` in `windows.rs` moved to `EMPTY_BETWEEN` in `window_answers.rs`,
among the frames that answer as Spark. Today's route and the bridged plan both answer 2.5, 4, 4, 9, 2.5, 7, 13, NULL.
The pin of the second shape of WINDOW-FRAME-FOLLOWING-1 (`window_temporal_range.rs`, 1 to 2 days FOLLOWING) holds
Spark's 30, NULL, 90, NULL, NULL.

**Results.** On the CI wheel of the final head's product code, against Spark 4.1.2 in both ANSI modes: the second
review's minimal case (1E16, 1, eight NULLs, 5, 7) answers 5, 12 and 7 at its last three rows on both doors, and the
row INSERT stores reads back in Spark as the same; the review's 366 rows per mode on the Spark door and 319 on the
native door that the second head lost are right again. A residue cell for every aggregate the rule can wrap and every
input type it can meet leaves 74 wrong rows on the Spark door and 59 on the native door, the rows the first head left
too, where the second head had 170 and 110. Among them are F2's rows in what INSERT, CTAS and MERGE store on the Spark
door, read back by Spark; the native door stores by INSERT and refuses CTAS into Iceberg and MERGE by name, as the
base does. The Python cells that store a residue of 1048576 and 0.3 by INSERT, CTAS and MERGE on the Spark door,
recorded on Spark, store Spark's rows within one part in a billion; on the second head's CI wheel they fail. In the
first review's differential no cell that the base or an earlier head answered as Spark answers otherwise, and the
cells move as at the second head: 882 repaired on the Spark door with ANSI on, 886 with it off, 511 on the native
door. The lane's own checks (the kit's 24 cells, RG0's 1,295 cells and the 50,000-row differential) ran on the second
head and were not run again. On GitHub's release wheels, in 24 pairs, the processor time against the base is 0.966 to
1.026 for the first review's (a) and (b), 0.995 to 1.007 for `count` and `sum` over BIGINT and DECIMAL where the
valued count falls to zero at every second row, 0.971 and 0.989 over an input sorted the other way, and 0.992 to 1.002
over 1,000,000 partitions of 5 rows (1.022 in a second block); `sum` with FILTER there costs 1.060 (and 1.045 in a first block), spread over the
wrapper's FILTER path in a profile, and not cured here. Where the answer needs the restart it is 1.089 for `sum` over
DOUBLE, 1.080 for `avg` over DOUBLE, 1.081 for `avg` over BIGINT, 1.070 for `var_pop`, a price the orchestrator
accepted on 25 December, and 1.067 for `min`, where the base answers wrong; against the first head the DOUBLE `sum`
and `avg` and `var_pop` cost 0.928 to 0.964 (12 pairs). Over frames that keep a value, `sum`, `avg` and `var_pop` over
DOUBLE are 0.976 to 1.005 of the base (12 pairs), and over 1,000,000 partitions of 5 rows the decision once for each
expression took 26 to 31 % off the second head.

**The third review, on the final head.** It measured against GitHub's release build of `ac6f6498d`, the code this
repair merges onto; the figures above are against `0333c31d4`, whose own times moved by 3 to 4 % between that
review's blocks. Where the base answers right and nothing restarts: 1.03 to 1.04 for `sum`, `avg` and `var_pop` over
frames that keep a value, and 1.06 for `sum` with FILTER over 1,000,000 partitions of 5 rows. Where a restart is
taken: 1.08 to 1.10 on four statements of that review, and 1.11 to 1.12 for `sum` and `avg` over floats when every
second frame holds no value. The orchestrator accepted these on 25 December as the price of the fix: only a frame
of this class pays them, and no committed reference workload holds one. The same review found that the restart
moves which rows F2 hits; card WINDOW-MOVING-FRAME-STATE-1 has the counts.

**Left.** F2: a retracting float accumulator cancels while values stay in the frame. `sum` and `avg` over DOUBLE keep
the residue of a large value that left: over 1E16, 1 and NULLs, the frame that holds only the 1 answers 0.0 where
Spark answers 1.0, and the variance and regression accumulators drift. The repair above ends that residue once the
frame holds no value; it does not end it while a value stays. `array_agg`'s empty value and NULL elements (O7, O8),
`corr`'s NULL for NaN (O6), `var_pop` of a single NaN (O5) and the refusal gaps (O9, O10) are RG0's other causes and
are not repaired here. The second review's older findings stand: the native door wraps a DECIMAL `sum` past its type
whatever the ANSI setting (X4); `i DIV 5` inside a nested subquery under a window fails to parse on the Spark door
(X5); `variance`, `first`, `last`, `any_value`, `every`, `some`, `std`, `kurtosis` and `mode` do not resolve there
(X6); interval averages and sums fail or answer wrong (X7); and the Spark door answers an aggregate with FILTER in a
window, which Spark refuses (X8). Frames outside the class keep O1 to O5. `sum(DISTINCT x)` over a DOUBLE in a frame
of the class then answered where it failed with an execution error; Spark refuses it by name, and since #1742
(2026-12-29) so does the Spark door. Two findings of the unit
have cards of 25 December: a DAY bound over a TIMESTAMP key is 24 hours on RePark and a calendar day on Spark, so New
York's daylight-saving change moves frames, also frames that hold the current row
([card](../cards-2026-12-25/window-range-day-bound-zone-1-card-2026-12-25.md)); and the retracting variance and
regression accumulators drift on every sliding frame
([card](../cards-2026-12-25/window-moving-frame-state-1-card-2026-12-25.md)).

The sentence above, "Frames that hold the current row and ROWS frames are right", holds only without NULL values (O2
to O4), without NaN (O1) and without that drift.

**To undo.** Revert the pull request's commits. That brings back the rows of the last frame that held rows after a
frame that held none, in what a query reads and in what INSERT, CTAS and MERGE store.

Up: [map.md](map.md).
