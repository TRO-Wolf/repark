# ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1 — what the limit on the Iceberg scan (#1711) left slower or open

**Rating: proposed S3 (the orchestrator; not yet rated by the owner).** Speed, and one condition that no code meets
today. No wrong value: the independent review compared 1,269 cells with Spark 4.1.2 and found no regression.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **From:** the independent review of
#1711 (its findings F6 to F11 and F16) and the orchestrator's timing. **Measured:** 2026-12-24 on release builds
made by GitHub, `staging` `72c87ec10` against the head of #1711 merged with it, three alternating rounds on 1 and
on 16 processors, over a table of 59,986,052 rows in 16 files (`l16`) and a table with position deletes
(`mor_pos`). The raw records are kept outside the tree, in the orchestrator's plan folder
(`results/t1711/limit.jsonl`, `table.txt`).

**Status:** filed; unit I8c started on it on 2026-12-24. #1711 merged as `0333c31d4` with these written in its
description: 53 of 78 statements faster, 15 within 5 %, 10 slower or reading more. Recounted from the raw
records, by the best of three rounds: all ten are slower, nine of them by 0.6 to 4.7 ms and one by 10.7 ms.

## Measured, slower than before #1711

| Statement | Processors | Before | After |
|---|---:|---:|---:|
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 100)` | 16 | 5.0 ms, 0 MB | 6.9 ms, 0.5 MB |
| the same over a table of one file | 16 | 4.6 ms | 8.0 ms |
| `limit(100).count()` | 16 | 2.7 ms | 3.4 ms |
| `SELECT count(*)` on the table with position deletes | 16 | 16.4 ms | 21.1 ms |
| `SELECT l_orderkey ... LIMIT 10` on that table | 16 | 8.4 ms, 13.8 MB | 9.3 ms, 0.7 MB |
| `SELECT l_partkey ... WHERE l_partkey = 155190 LIMIT 100` (25 rows match) | 16 | 84.6 ms | 95.3 ms |

1. **A count over a limit is no longer answered from statistics.** Before, the plan was a constant
   (`ProjectionExec: expr=[100 as count(*)]` over `PlaceholderRowExec`) and no scan ran; now a scan with
   `fetch=100` opens three files. By the review's reading: the scan reports unknown statistics whenever it
   carries a limit, and before #1711 it dropped the limit when it had several partitions. Its proposal, not
   built: keep the limit that arrives through `provider.scan` off the scan and let `with_fetch` set the cap,
   which would also give a table of one partition the statistics answer it never had.
2. **A fixed cost on 16 partitions over a table with deletes**: about 5 ms on a count, with the same bytes read
   (2.2 MB), and 1 ms on a small limit, which reads fewer bytes than before (0.7 MB against 13.8 MB). On one
   processor the times are equal.
3. **A limit that cannot be filled waits for the first partition.** The others start once the first has looked at
   65,536 rows without filling the cap. By the best of three rounds the statement takes 95.3 ms where it took
   84.6 ms; round by round 4.8, 24.1 and 15.9 ms more, with the same bytes read (230 MB).

## By reading, not measured

4. The page index is loaded and kept on reads whose cap never reaches the Parquet reader (the `_pos` and
   `_row_id` paths, and rows removed after decoding). Local byte counts were not worse; requests to an object
   store were not counted.
5. Rows removed by deletes do not count as rows looked at, so the other partitions wait for a first partition
   whose first rows are mostly deleted.
6. Within one partition the cap does not stop further files from opening: a count over `LIMIT 10` on a table of
   16 files read as one partition opens all 16 and decodes 800,000 rows. That was so before #1711 too.
7. On a format-version-3 table with deletion vectors, the largest read of a session is up to 3.4 times what it
   was (1,113 KB against 330 KB), because the footers and page indexes load at the first statement that opens
   the gate; the median read is at or below what it was.
8. **One plan run twice at once would share one gate**, and the second run could then return no rows. Nothing in
   the tree runs one physical plan twice at once (by reading, and three probes with two threads gave exact
   answers), and DataFusion's own file scan has the same contract. A path that did so would need a gate for
   each run.
9. A test pins `files_opened == 1` for a small limit on eight partitions
   (`parallel_small_scan.rs`), which is a detail of the gate's schedule and would break under a harmless change.

Not measured at all: requests and bytes against the S3 stand-in. TPC-H at scale 10 was within 1 % in the lane's
third run and above its own bar in the first two (run 1: nine queries above 1.05; run 2: five).

Up: [map.md](map.md).
