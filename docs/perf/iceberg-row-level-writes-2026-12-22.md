# Row-level Iceberg writes in parallel, December 22, 2026

DELETE, UPDATE and MERGE used to scan the target in one task and encode every new file in one
task. They now do both in parallel. On 15 million rows, copy-on-write DELETE and UPDATE are four
to five times faster on a loaded host and more on a quiet disk. They are level with or ahead of
Spark only when the disk is quiet. Copy-on-write MERGE is three times faster, and the
merge-on-read statements three to eight times. The rows are the same.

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

A second measurement of the same two builds, three alternating rounds on a loaded host (medians):

| Statement | Before (s) | After (s) | Faster by | Spark (s) |
|---|---:|---:|---:|---:|
| Copy-on-write MERGE | 22.8 | 7.7 | 3.0 | 12.0 |
| Copy-on-write DELETE | 26.4 | 5.2 | 5.1 | 3.9 |
| Copy-on-write UPDATE | 23.6 | 4.9 | 4.8 | 3.9 |
| Merge-on-read MERGE | 12.0 | 4.6 | 2.6 | 5.8 |
| Merge-on-read DELETE | 4.4 | 0.56 | 7.9 | 1.3 |
| Merge-on-read UPDATE | 5.3 | 0.96 | 5.5 | 2.1 |

In its quietest round, copy-on-write DELETE and UPDATE took 1.9 and 2.1 seconds. Three more rounds
with the cleanup of failed statements, on a faster disk, had medians of 1.6 and 1.8, against 24.1
and 21.4 before. So the disk decides whether these two beat Spark. The other four were ahead of
Spark's earlier time in every measurement.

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

## Memory and the number of writers

One DELETE of 1% of 64,000,000 rows in 64 files of 26 MB, copy-on-write, `target_partitions` 64.
The host allowed 26 processors. Every run rewrote all 64 files.

| Setting | New files open at once | Files added | Peak memory (GiB) |
|---|---:|---:|---:|
| Default, three runs | 26 | 64 | 4.0, 4.3 and 4.3 |
| `repark.write.max-concurrent-files` = 4, two runs | 26 | 64 | 4.0 and 4.2 |
| `repark.write.max-concurrent-files` = 1, two runs | 1 | 4 | 4.0 and 4.3 |
| 4, with 64 worker threads, three runs | 46, 63 and 64 | 64 | 5.1, 6.2 and 7.2 |

- The process held 0.3 to 0.6 GiB before the statement. The figures include it.
- A limit of 4 does not limit a rewrite, and one writer needs as much memory as 26. The scan and
  the encoders of the running tasks use it, so the number of processors decides.
- `CREATE TABLE AS SELECT` has read the setting this way since it became parallel. The
  [session guide](../guide/session-and-conf.md#iceberg-writers) now says which writes it limits.

## Files after a failure

A DELETE, UPDATE or MERGE that fails or is cancelled used to leave files that no snapshot names.
The previous build did so too: a MERGE whose INSERT overflowed left a file of zero bytes, in both
modes. Now the statement records every path it opens and deletes them.

| How the statement ends | Files at that moment | What removes them |
|---|---|---|
| An error in the rows of a partition | The open file of each running writer, and every finished file | The statement, before it returns the error |
| A read, open, write or close that fails | The same, with the file that failed | The same |
| An error before the first row | None. A writer opens its file at its first row | Nothing to remove |
| A step between the data files and the commit fails | All data files, perhaps delete files | The statement |
| The commit is refused, or loses to a conflicting commit | All data and delete files, manifests and the manifest list | The statement |
| The statement is dropped before the commit request was sent | Any of the above | The drop itself. A task that is still running cannot create another file |
| The outcome of the commit is unknown | All of them | Nothing, on purpose. The commit may have landed |
| The statement is dropped after the request was sent | All of them | Nothing, for the same reason |
| The process is killed | Any of the above | Nothing. `remove_orphan_files` finds them |

An object store differs, from reading the code of the S3 writer (OpenDAL 0.55). No cloud service
was called.

| File at the moment of the failure | What S3 holds | After an error | After a drop |
|---|---|---|---|
| Opened, second part not reached | Nothing. The writer keeps the first part, 5 MiB or more, in memory | Nothing | Nothing |
| Opened, second part reached | An unfinished multipart upload. Listings do not show it | It stays. RePark does not abort it | It stays |
| Finished | A complete object | Deleted | It stays: deleting needs a request, and a drop cannot wait for one. A warning names the path |

There is never an empty object. A bucket rule that aborts incomplete multipart uploads removes the
second kind, and `remove_orphan_files` the third.

The tests fail or hang every storage call of each statement in turn, 3,667 calls in 90 cases, and
compare the folder and the rows after each one.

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
