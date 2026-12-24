# DISPLAY-TAIL-FULL-READ-1 — showing a table reads all of it for its last rows, and `tail(n)` collects every row

**Rating: proposed S3 (the orchestrator; not yet rated by the owner).** Speed and memory. Every answer is right.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`), from the timing of #1711, whose `show`
cell did not move. **Measured:** 2026-12-24 on a release build of `staging` `72c87ec10` made by GitHub, on 16
processors, over an Iceberg table of 59,986,052 rows and 16 columns in Parquet files; each cell in a process of
its own, time and bytes read of the call alone.

**Status:** filed, not dispatched. How a DataFrame looks is the release owner's (it follows the repark-dotnet
table, with first and last rows); how the last rows are fetched is not part of the look.

## Finding

| Call | Time | Read |
|---|---:|---:|
| `spark.table(t).show(20)`, default display | 2.1 s | 2,082 MB |
| `spark.table(t).count()` | 0.01 s | 0.1 MB |
| the first 21 rows, `limit(21).toArrow()` | 0.17 s | 112 MB |
| `SELECT * FROM t LIMIT 10 OFFSET 59980000` | 1.8 s | 1,661 MB |
| `spark.table(t).tail(10)` | did not return in 90 s | not measured |

1. **The display.** It prints the shape, the first rows and the last rows. The last rows come from
   `_preview_tail_rows` (`spark/dataframe/display.py`), which asks for a limit with a skip of the row count less
   the rows it shows. A limit with a skip reads the rows it skips: the fourth row of the table above. In the
   timing of #1711 the same call took about 1 second on 16 processors and 9 on one, and read 1.66 GB, before
   and after that change.
2. **`tail(n)`.** It collects the whole result as Python rows and then slices
   (`spark/dataframe/core.py`; its docstring says so).

## What a unit would do

Fetch the last rows of a plain table read from its last files, by the row counts the table already has, and keep
the limit with a skip for every other plan. Give `tail(n)` the same route, and for other plans keep only the last
rows while reading.

Up: [map.md](map.md).
