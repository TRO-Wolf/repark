# WINDOW-LIMIT-FRAMES-1 — a window value taken under a `LIMIT` without `ORDER BY` lost rows of its frame

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A wrong value with no error, on the default
path of both doors; an `INSERT ... SELECT ... LIMIT` stored it. The published 1.5.13 has it.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1711 (its finding F1, on the base wheel as well). **Measured:** 2026-12-24 on the 1.5.13 from PyPI, on `staging`
`72c87ec10` and on the wheel of the fix, against Spark 4.1.2 live.

**Status:** part 1 fixed by #1715 (`2fc2b6eaa`). Part 2 open, not dispatched.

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
| SQL, both doors, two Parquet files: `sum(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) ... LIMIT 9` | wrong in 1 to 5 of every 10 runs |
| the same with `ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING`, `1 PRECEDING AND 1 FOLLOWING`, `ROWS UNBOUNDED PRECEDING` | wrong |
| DataFrame API on 1.5.13, four processors: `row_number`, `rank`, `lag`, `sum` over `Window.partitionBy("k").orderBy("id")`, then `limit(9)` | wrong in 6 to 10 of 20 runs |
| `limit(9).collect()`, `take(9)`, `head(9)`, `limit(9).toPandas()`, `withColumn(...).limit(9)` of a column with `rowsBetween(-2, 0)` | wrong |
| the SQL statement over two Iceberg tables | wrong in 8 and in 9 of 12 runs |
| ten runs of `INSERT INTO ... SELECT ... LIMIT 9` into an Iceberg table | 24 wrong sums stored, of 90 |
| the statement without the limit; in SQL `row_number`, `lag`, `lead` and a running sum with their default frame; a window without `PARTITION BY`; an input read as one partition; the `ta` indicators; `show()` | right |

On the native door of a release build, four processors, 30 runs a frame, four frames: at the defaults 10 to 12
runs wrong; with `enable_topk_repartition` off alone, none; with `enable_window_limits` off alone, none; with
`enable_topk_dynamic_filter_pushdown` off alone, 11 to 22.

## Part 1 (done)

Every session sets `optimizer.enable_window_limits = false` (`df_guards.rs`), so that no sort below a window
carries a fetch. Pins: `session/tests/df_guard.rs` and
`python/repark/tests/session/test_window_limit_frames_1.py`. A session on 1.5.13 avoids the defect with
`SET datafusion.optimizer.enable_window_limits = false`.

What it costs, on a release build: a moving sum under `LIMIT 20` over 60 million rows takes 0.53 s and 4.2 GiB
where it took 0.13 s and 1.4 GiB; over 15 million rows 0.22 s where it took 0.10 s; a window without
`PARTITION BY`, which was right, 0.14 s where it took 0.06 s.

`RESET` of the key by name returns DataFusion's default and the wrong values with it: card NAN-MINMAX-RESET-1.

## Part 2 (open)

Keep the limit below the window and turn off only the copy under the repartition. Measured right in every run
above, and it keeps the limited sort, which is most of the speed. Before it replaces part 1 it has to show:

- that nothing else reads the fetch of a sort below a window as one top-N over the whole result. The first
  candidate to read is the dynamic filter that a limited sort hands to the scan
  (`enable_topk_dynamic_filter_pushdown`): if the partitions of one sort share it, a partition of small keys can
  prune rows another partition needs. The measurement above used inputs too small for that filter to act;
- that a window without `PARTITION BY` and a statement with an `ORDER BY` that matches the window keep their
  answers, on inputs of several partitions, in the row-membership check of unit OPT2.

Up: [map.md](map.md).
