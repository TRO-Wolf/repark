# DISPLAY-TAIL-FULL-READ-1 — showing a table reads all of it for its last rows, and `tail(n)` collects every row

**Rating: proposed S3 (the orchestrator; not yet rated by the owner).** Speed and memory. Every answer is right.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`), from the timing of #1711, whose `show`
cell did not move. **Measured:** 2026-12-24 on two release builds made by GitHub, `staging` `72c87ec10` (before
#1711) and `0333c31d4` (the product code of the third candidate), on 16 processors with the machine under load,
over an Iceberg table of 59,986,052 rows and 16 columns in 16 Parquet files; each cell once, in a process of its
own, time and bytes read of the call alone. Raw output outside the tree, in the orchestrator's plan folder
(`results/t1711/display-cells-2026-12-24.txt`).

**Status:** filed, not dispatched. How a DataFrame looks is the release owner's (it follows the repark-dotnet
table, with first and last rows); how the last rows are fetched is not part of the look.

## Finding

| Call | Before #1711 | The third candidate |
|---|---:|---:|
| `spark.table(t).show(20)`, default display | 2.4 s, 2,082 MB | 2.8 s, 1,666 MB |
| `spark.table(t).count()` | 0.01 s, 0.1 MB | 0.02 s, 0.1 MB |
| the first 21 rows, `limit(21).toArrow()` | 0.45 s, 291 MB | 0.26 s, 8 MB |
| `SELECT * FROM t LIMIT 10 OFFSET 59980000` | 2.0 s, 1,661 MB | 1.9 s, 1,661 MB |
| `spark.table(t).tail(10)` | not run | stopped after 90 s without an answer |

1. **The display.** It prints the shape, the first rows and the last rows. The last rows come from
   `_preview_tail_rows` (`spark/dataframe/display.py`), which asks for a limit with a skip of the row count less
   the rows it shows. A limit with a skip reads the rows it skips: the fourth row of the table above. In the
   timing of #1711, by the best of three rounds, the same call took 1.05 s before that change and 1.08 s after
   it on 16 processors, where it read 2.07 GB before and 1.66 GB after, and 9.0 and 9.2 s on one processor. The
   single calls of the table above took about twice those best times; why was not traced.
2. **`tail(n)`.** It collects the whole result as Python rows and then slices
   (`spark/dataframe/core.py`; its docstring says so).

## What a unit would do

Fetch the last rows of a plain table read from its last files, by the row counts the table already has, and keep
the limit with a skip for every other plan. Give `tail(n)` the same route, and for other plans keep only the last
rows while reading.

Up: [map.md](map.md).
