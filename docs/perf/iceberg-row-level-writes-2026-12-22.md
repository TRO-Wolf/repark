# Row-level Iceberg writes in parallel, December 22, 2026

DELETE, UPDATE and MERGE used to scan the target in one task and encode every new file in one
task. They now do both in parallel. On 15 million rows, copy-on-write DELETE went from 24.8 to 3.6
seconds, UPDATE from 23.4 to 3.8 and MERGE from 23.9 to 7.9. The rows are the same.

## Result

The table has 15,000,000 TPC-H `orders` rows in 15 files and no partitions. Each statement changes
1% of the rows, spread over every file. MERGE updates 150,000 rows and inserts 150,000.

| Statement | Before (s) | After (s) | Spark (s) | After, without file sync (s) | Files added, before | After |
|---|---:|---:|---:|---:|---:|---:|
| Copy-on-write MERGE | 23.9 | 7.9 | 12.0 | 4.3 | 4 | 15 |
| Copy-on-write DELETE | 24.8 | 3.6 | 3.9 | 1.0 | 4 | 15 |
| Copy-on-write UPDATE | 23.4 | 3.8 | 3.9 | 1.4 | 1 | 15 |
| Merge-on-read MERGE | 11.6 | 3.1 | 5.8 | 2.9 | 4 | 4 |
| Merge-on-read DELETE | 3.9 | 0.4 | 1.3 | 0.3 | 0 | 0 |
| Merge-on-read UPDATE | 5.2 | 1.0 | 2.1 | 0.8 | 4 | 4 |

- Each number is the median of three runs. Runs of the two builds alternated on a shared host with
  64 processors. Both builds use the `profiling` profile, without debug assertions.
- The Spark column is the earlier measurement of the same script, Spark 4.1.2 with Iceberg 1.11.0
  on all processors. It was not repeated.
- **File sync dominates the copy-on-write times.** RePark syncs every new file. Spark on a local
  file system does not. During these runs the disk synced a 400 MB file at 96 to 153 MB/s. The
  sync took 2.2 to 3.8 seconds of each copy-on-write statement. An earlier set of three runs
  with a build of the same design, when the disk reached 510 to 577 MB/s in two rounds, had a
  median of 5.1, 3.8 and 4.4 seconds, and its best round took 5.1, 1.7 and 2.0.
- Peak memory of the process during the copy-on-write DELETE fell from 7.1 GiB to 2.5 GiB.

The repository's probe on 16 processors, with less compressible rows (medians of three):

| Layout | Statement | Before (s) | After (s) |
|---|---|---:|---:|
| Copy-on-write, version 2 | MERGE | 25.4 | 10.5 |
| | DELETE | 25.5 | 8.5 |
| | UPDATE | 26.3 | 9.5 |
| Merge-on-read, version 2 | MERGE | 8.0 | 2.9 |
| | DELETE | 3.2 | 0.3 |
| | UPDATE | 4.0 | 1.1 |
| Merge-on-read, version 3 | MERGE | 8.7 | 2.6 |
| | DELETE | 3.0 | 0.2 |
| | UPDATE | 3.9 | 1.0 |

In a separate single run the sync alone took 5.5 seconds of each copy-on-write statement in this
table.

## Where the time went

Processor seconds, from one sampled run of each build. The sampler interrupts every thread each
4 ms of its own processor time. "Sync" is wall time in `fsync`.

| Statement | Build | Wall | Scan | Filter, projection | Hash repartition | Join, window | Encode | Commit | Memory and other | Sync |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Copy-on-write MERGE | before | 22.9 | 20.0 | 1.7 | 3.5 | 11.8 | 8.2 | <0.1 | 5.9 | 0.4 to 10.3 |
| | after | 4.1 | 19.7 | 2.0 | 6.8 | 2.0 | 12.2 | 0.1 | 4.5 | 0.4 |
| Copy-on-write DELETE | before | 24.2 | 5.2 | 0.3 | 4.6 | 10.2 | 8.1 | <0.1 | 2.1 | 0.4 to 4.3 |
| | after | 2.6 | 3.8 | 0.8 | 0 | 0 | 9.7 | 0.1 | 1.1 | 1.3 |
| Copy-on-write UPDATE | before | 27.7 | 5.7 | 0.3 | 5.0 | 10.8 | 8.0 | <0.1 | 2.3 | 0.5 to 4.3 |
| | after | 2.8 | 6.6 | 0.9 | 0 | 0 | 10.4 | 0.1 | 1.7 | 1.7 |
| Merge-on-read MERGE | before | 11.1 | 18.2 | 1.2 | 3.3 | 1.4 | 0.4 | 0.1 | 3.8 | 0.1 to 0.2 |
| | after | 2.5 | 16.4 | 1.2 | 5.4 | 1.5 | 0.3 | 0.1 | 3.4 | 0.1 |
| Merge-on-read DELETE | before | 3.9 | 2.8 | 0.5 | 0.3 | 0 | 0 | 0.1 | 0.6 | 0.1 |
| | after | 0.3 | 1.0 | 0.3 | 0.1 | 0 | 0 | 0.1 | 0.1 | 0.1 |
| Merge-on-read UPDATE | before | 4.9 | 2.9 | 0.8 | 0.6 | 0 | 0.2 | 0.1 | 0.7 | 0.1 to 0.3 |
| | after | 0.9 | 4.5 | 1.7 | 0.4 | 0 | 0.1 | 0.1 | 0.8 | 0.1 |

The sync range of the first build is from its six benchmark runs. Its sampled run did not time it.

The old copy-on-write DELETE spent its 24 seconds almost entirely on one processor:

| Seconds | Work | Tasks |
|---|---|---|
| 0 to 3.2 | Scan all nine columns and filter | 1 scan |
| 3.2 to 10.7 | Scan again and hash every row on its file path and position | 1 |
| 10.7 to 12.0 | Join. The build side was the whole target | up to 27 |
| 11.2 to 21 | Encode, four writers taking turns in one task | 1 |
| 21 to 24.2 | Sync, one file at a time | 1 |

So write fan-out was one of three causes. The single scan partition and the join that held the
table were the other two.

## What changed

- The target scan has one partition per file group and reads only the columns a query names.
- Copy-on-write DELETE and UPDATE drop the selected positions while they read each file. The join
  is gone.
- MERGE still joins. The scan now reports its row count, so the join builds on the smaller side.
- New files come from the node that CREATE TABLE AS SELECT already used, with one task per group.
  No code here starts a task. DataFusion does.
- Statements whose condition is an IN list, a BETWEEN or similar, or that have none, run in the
  vendored Iceberg plans. Their copy-on-write rewrite runs in parallel as well: 2 to 6 seconds
  in single runs instead of 21. Merge-on-read is unchanged there: about 3 seconds for 1% of the
  rows, and 23 to 28 for an UPDATE without a condition.

## File layout

- A rewrite of K files opens at most K writers, at most `target_partitions`, and at most one for
  each 10 MiB of source files (`datafusion.optimizer.repartition_file_min_size`).
- The 10 MiB rule keeps snapshot operations as they were. Without it, small files stayed apart. A
  later DELETE could then empty every file it touched, and its snapshot was labelled `delete`
  where Spark and the previous build record `overwrite`. The safety suite found this.
- A statement can still get a different label when large files stay apart and a later DELETE empties
  all of them. Spark's label depends on its layout in the same way.
- A partitioned MERGE, and an UPDATE that assigns a partition column, use one writer per partition
  value. Many files in one partition are therefore still encoded by one task.
- A table with a declared sort order is still sorted and written in one task.
- If a MERGE source has no row count, the join still builds on the target, as before.

## Checks

- The [golden recording](../cutover/golden-metadata-2026-12-22.md) is equal at the logical level.
  At the exact level 4 of 1,001 steps differ, in `scale-v2-cow` and `scale-v3-cow`: the DELETE of
  step 3, and step 6, which removes the files of step 3. The number of files, the counters, the
  rows and the row IDs are equal. The 11 files now hold consecutive IDs, because the rewrite no
  longer follows the join's order. The committed baseline needs replacing.
- That script runs with one partition. With eight partitions and four writers the two builds are
  also equal at the logical level, three times out of three.
- The safety suite passes 923 of 923 cases with the verdicts of the previous build, three times.
- No cell of the 896-cell Iceberg matrix moved.

## Reproduce

```sh
python python/repark-parity/bench/writepath/gen_orders.py --rows 15000000 --out orders.parquet
python python/repark-parity/bench/writepath/probe_dml.py --engine repark --layout cow \
  --source orders.parquet --scratch SCRATCH_DIRECTORY
```
