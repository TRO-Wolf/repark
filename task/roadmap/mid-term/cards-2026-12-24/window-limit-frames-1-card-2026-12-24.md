# WINDOW-LIMIT-FRAMES-1 — a window value taken under a `LIMIT` without `ORDER BY` lost rows of its frame

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A wrong value with no error, on the default
path of both doors; an `INSERT ... SELECT ... LIMIT` stored it. The published 1.5.13 has it.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1711 (its finding F1, on the base wheel as well). **Measured:** 2026-12-24 on the 1.5.13 from PyPI, on `staging`
`72c87ec10` and on the wheel of the fix, against Spark 4.1.2 live. Part 2 was measured by unit OPT2 on the wheel
of the third candidate (`416f7a286`) and repeated by the orchestrator on its release build. Raw outputs are
outside the tree, in the orchestrator's plan folder (`results/w1/out`, `results/opt2`).

**Status:** part 1 fixed by #1715 (`2fc2b6eaa`). Part 2 as first proposed is refuted by measurement. A second
setting is right and as fast in the runs made so far; it is not swept, and the rule that would apply it is not
designed.

## Finding

Two rules of DataFusion 54.1.0, each on by default, are wrong together:

1. `optimizer.enable_window_limits` (`limit_pushdown_past_window.rs`) gives the sort below a window the limit as a
   fetch, grown by the rows the frame reads ahead, when every window expression has a `ROWS` frame whose end is not
   `UNBOUNDED FOLLOWING`.
2. `optimizer.enable_topk_repartition` (`topk_repartition.rs`) copies a sort that has a fetch to the input side of
   a hash repartition directly under it, when the hash keys are a prefix of the sort keys. A window's sort is on
   its partition keys and then its order keys, so the condition holds.

The copy keeps each input partition's first rows over all keys. That is enough for one top-N over the whole
result. A window partition, though, can then receive some of its rows and not the rows between them, and a `LIMIT`
without `ORDER BY` returns rows whose window value lost rows. It needs an input read as several partitions, and it
depends on the schedule.

## Measured

| Cell | At DataFusion's defaults |
|---|---|
| SQL on 1.5.13, both doors, two Parquet files, ten runs a cell: `sum(id)` and `avg(id)` `OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) ... LIMIT 9`, and `sum(id)` over `CURRENT ROW AND 2 FOLLOWING` | wrong in up to 4 of 10 runs; each of the three wrong on at least one door |
| the DataFrame forms of a column with `rowsBetween(-2, 0)` on 1.5.13: `limit(9).collect()`, `take(9)`, `head(9)`, `limit(9).toPandas()`, `withColumn(...).limit(9)` | wrong in 1 to 3 of 10 runs; `limit(9).collect()` in 6 of 10 in a second run |
| DataFrame API on 1.5.13, four processors, 20 runs a cell: `row_number`, `rank`, `lag`, `sum` over `Window.partitionBy("k").orderBy("id")`, then `limit(9)` | wrong in 2 to 8 of 20 runs; `lead` in none |
| the SQL statement over an Iceberg table with position deletes, release build of `72c87ec10`, four processors | wrong in 11 of 12 runs |
| the same over an Iceberg table of 16 files | right in 12 of 12 runs; a first run, whose output was not kept, had it wrong in 8 of 12 |
| `INSERT`, `CREATE TABLE AS SELECT` and `MERGE` of three such statements under `LIMIT 9` on 1.5.13, measured by unit OPT2, 30 runs a cell | a row that is not in the unlimited answer stored in 7 to 24 of 30 runs, in all nine cells |
| the statement without the limit; in SQL `row_number`, `lag`, `lead` and a running sum with their default frame; a window without `PARTITION BY`; an input of one file; the `ta` indicators; `show()` | right |

Why `row_number` is right in SQL and wrong through the DataFrame API was not traced.

On the native door of the release build of `72c87ec10`, four processors, 30 runs a frame, four frames: at the
defaults 3 to 10 runs wrong; with `enable_topk_repartition` off alone, none; with `enable_window_limits` off
alone, none; with `enable_topk_dynamic_filter_pushdown` off alone, 7 to 12. A first run, whose output was not
kept, gave 10 to 12 at the defaults and 11 to 22 with the last setting; unit OPT2 measured 9 to 14 of 30 at the
defaults on 1.5.13, on both doors.

## Part 1 (done)

Every session sets `optimizer.enable_window_limits = false` (`df_guards.rs`), so that no sort below a window
carries a fetch. Pins: `session/tests/df_guard.rs` and
`python/repark/tests/session/test_window_limit_frames_1.py`. A session on 1.5.13 avoids the defect with
`SET datafusion.optimizer.enable_window_limits = false`.

What it costs, on the release build of the third candidate, by the best of three runs in each of three rounds at
a load of 7 to 10: a moving sum under `LIMIT 20` over 60 million rows takes 0.67 to 0.72 s and 4.2 to 4.7 GiB
where it took 0.12 to 0.13 s and 1.3 to 1.4 GiB; over 15 million rows 0.23 to 0.25 s where it took 0.10 to
0.12 s; a window without `PARTITION BY`, which was right, 0.12 to 0.13 s where it took 0.06 to 0.07 s. An hour
earlier, at a load of 21, the same kit gave 0.64 to 1.25 s against 0.14 to 0.20 s for the first statement. The
first measurement, with its output not kept, gave 0.53 s against 0.13 s, 0.22 s against 0.10 s and 0.14 s
against 0.06 s.

`RESET` of the key by name returns DataFusion's default and the wrong values with it: card NAN-MINMAX-RESET-1.

## Part 2 (the first proposal is refuted; a second one is right so far and not yet swept)

The proposal was to keep the limit below the window and turn off only the copy under the repartition
(`enable_window_limits` on, `enable_topk_repartition` off). The four frames above are right with it in 30 runs
each. On wider inputs it is not safe:

- Unit OPT2 ran it over 3,458 cells on four processors and 3,378 on 16, on the wheel of the third candidate. Two
  cells on the native door returned rows whose window value had lost rows, in 1 and in 2 of 30 runs on four
  processors, both over an input whose large file the scan splits; none on 16.
- A statement over two files that OPT2 made for it,
  `count(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) ... LIMIT 9`,
  was wrong in 7 of 780 runs on the native door, and a larger variant in 1 of 20 on the Spark door.
- Repeated by the orchestrator on the release build of the third candidate, native door, four processors, 400
  runs a setting, twice: with the proposal, 6 and 3 runs returned rows that are not in the unlimited answer; with
  the guard of part 1, none; with the proposal and `enable_topk_dynamic_filter_pushdown` off, 14 and 2; with the
  proposal and `repartition_windows` off, none.

The reason, by reading DataFusion 54.1.0 and not instrumented: a sort that carries a fetch makes one dynamic
filter for all its partitions (`sorts/sort.rs`, `topk/mod.rs`), and each partition's top-K drops the incoming
rows that fail it. Below a window every hash partition needs its own first rows, so the threshold that one
partition sets makes another drop rows of its own window partitions. Turning off the filter's pushdown into the
scan does not help, because the top-K applies the filter itself.

A second setting keeps the limit and leaves the window's input as one partition (`enable_window_limits` on,
`repartition_windows` off), so that the limited sort is one top-N over the whole input, which is what its fetch
means. In the runs made so far it is right and as fast as DataFusion's default: no wrong run in 1,100 runs of
the two-file statement (300 by OPT2, 800 by the orchestrator), and 0.12 to 0.14 s for the 60-million-row
statement, where the default takes 0.12 to 0.13 s and the guard 0.67 to 0.72 s. It has not had OPT2's sweep. Set
for a whole session it would take the parallel sort from every window, so it needs a rule of RePark's own that
applies it to a statement whose limit sits above a window; that rule is not designed.

So the guard of part 1 stays until that setting has passed the row-membership check and the rule exists. The
check needs several hundred runs a cell on four processors: the first proposal failed in about one run of a
hundred of the statement made for it, and in 2 of 3,458 cells of the sweep at 30 runs a cell.

On the default path OPT2 found no window, join, sort, scan, generator or stored-row cell with a row outside the
unlimited answer, in 16,686 cells and 333,720 runs on the wheel of the third candidate. Its only failing cells
are the limited aggregation that drops groups whose `min` or `max` is NULL; the fix for that is in #1705, which
is open.

Up: [map.md](map.md).
