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

Up: [map.md](map.md).
