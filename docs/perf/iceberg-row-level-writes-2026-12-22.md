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

A DELETE, UPDATE, MERGE, INSERT or INSERT OVERWRITE that failed or was cancelled used to leave files
that no snapshot names. The previous build did so too: a MERGE whose INSERT overflowed left a file
of zero bytes, and a failed INSERT left one for each writer. Now the statement records every path it
opens and deletes them. The DataFrame writers use the same statements.

| How the statement ends | Files at that moment | What removes them |
|---|---|---|
| An error in the rows of a partition | The open file of each running writer, and every finished file | The statement, before it returns the error |
| A read, open, write or close that fails | The same, with the file that failed | The same |
| An error before the first row | None. A writer opens its file at its first row | Nothing to remove |
| A step between the data files and the commit fails, also the check for conflicts | All data files, perhaps delete files | The statement |
| The catalog reports a conflict, and no retry succeeds | All data and delete files, manifests and the manifest list | The statement |
| The local catalog refuses the commit for a version gap | The same | The statement |
| The statement is dropped before the commit request was sent, or after a conflict | Any of the above | The drop itself. A task that is still running cannot create another file |
| Any other error from the catalog, also an unknown outcome | All of them | Nothing, on purpose. The commit may have landed |
| The statement is dropped while the request is under way | All of them | Nothing, for the same reason |
| The process is killed | Any of the above | Nothing |

`remove_orphan_files` reclaims what the last three rows leave.

**After a commit error that does not prove a refusal, the files stay.** A deleted file under a
committed snapshot cannot be repaired, and an orphan file only costs space. Spark's writer has the
same rule: it cleans up after a `CleanableFailure` only.

### Why a conflict is proof

`CatalogCommitConflicts` is the only error kind that counts as a refusal. It is proof in every
catalog that RePark ships:

| Catalog | Why a conflict means that this commit is not in place |
|---|---|
| Glue | The update is sent once, with the retry of the AWS SDK switched off. RePark sends it again only after a throttle, which Glue answers before it works on the request. So the conflict is about another commit |
| S3 Tables | The same, with the version token of the table |
| Memory | It compares its pointer with the base of the commit, in process, before it moves the pointer. If a version file is already in place when the comparison fails, the error is "commit state unknown" and not a conflict |
| Local, `type=hadoop` on a local path | It compares the base before it writes, and creates the version file with one hard link. Nothing fails after that |
| A version file `vN.metadata.json` on any store | "The file exists" is checked by reading the file back |

Other kinds are not proof. Access denied, a timeout and a server error can each follow a request
that was applied. A version gap in the local catalog is `DataInvalid`, a kind that other catalogs
use for other things, so the kind proves nothing. The local catalog finds the gap before it writes
the version file and marks that one error as a refusal in which nothing was committed
(`Error::nothing_committed`). The statement deletes its files after that error, and after no other
`DataInvalid`.

### Why the version file is read back

The exclusive create can say "the file exists" about its own file. OpenDAL sends a conditional put
again when the reply to the first one is lost, and the second one meets the first. A test with the
real S3 client and a local server shows it: one put is stored and its reply cut, the client sends
the put again and gets 412. The commit then failed although its version file was in place, and the
session kept pointing at the version before it. A hard link over NFS can do the same.

So the commit reads the file back. Equal bytes mean that this commit wrote it, and the commit
succeeds. Other bytes are a conflict. If the read fails, the outcome is unknown.

Equal bytes identify the commit. The metadata of a commit that adds a snapshot holds the random id of
that snapshot, the name of its manifest list, which has a random UUID, and the time of the commit in
`last-updated-ms`. Two writers can produce equal bytes in one case: both make the same change that
adds no snapshot, for example the same table property, on the same version and in the same
millisecond. Both are told that they succeeded. That is right, because the table is in the state
that each asked for, and such a commit has no data files.

### Object stores

An object store differs, from reading the code of the S3 writer (OpenDAL 0.55). No cloud service
was called.

| File at the moment of the failure | What S3 holds | After an error | After a drop |
|---|---|---|---|
| Opened, second part not reached | Nothing. The writer keeps the first part, 5 MiB or more, in memory | Nothing | Nothing |
| Opened, second part reached | An unfinished multipart upload. Listings do not show it | It stays. RePark does not abort it | It stays |
| Finished | A complete object | Deleted | It stays: deleting needs a request, and a drop cannot wait for one. A warning names the path |

There is never an empty object. A bucket rule that aborts incomplete multipart uploads removes the
second kind, and `remove_orphan_files` the third. An INSERT that fails stops its other writers. Its
cleanup waits for every storage request of the statement that is under way and refuses every later
one, also the `close` that would finish an upload. A request keeps running when the writer task that
sent it is stopped, so the cleanup waits for it too.

### A writer that is still running

A failed INSERT into a partitioned table at times left a Parquet file of zero bytes in
[its test](../../python/repark/tests/iceberg/test_ice_failed_row_level_1.py) on four busy
processors. A trace of the system calls showed the order. A writer task of `IcebergWriteExec` had
recorded the path of its first file and was still in `mkdir` for the partition directory, 10 ms on a
busy processor. Meanwhile the statement failed. Its cleanup found no file at that path and returned
the error. Then the writer created the file, saw that the statement had ended and deleted it 3 ms
later. The test listed the folder in between.

On an object store the same order left a complete object for good. The test of the
[S3 Tables stand-in](../../python/repark/tests/iceberg/test_ice_failed_store_write_1.py) left one in
1 of 50 runs. The INSERT stops its other writer tasks when the first one fails. A task stopped while
its `close` was waiting for the reply dropped that request, but the store had received it. The cleanup
deleted the path before the store wrote the object.

So `WriteAttempt::finish` now waits. It marks the attempt as discarded, waits until no storage call
of the attempt is under way, and then deletes the recorded paths. A call that starts later is
refused. This covers `writer`, `write` and `write_new` of the recording storage, and `write` and
`close` of each writer it returns. `write`, `write_new` and `close` can make an object appear, so each
runs as a task of its own on the runtime. A writer task that is stopped no longer stops the request
it sent. The request finishes, finds the attempt discarded and deletes what it made, and `finish`
waits for it. `writer` and the `write` of a writer create no object on a store. The local file system
creates the file inside one poll, so a stopped task cannot leave a creation half done.

A successful statement does not wait. The wait lasts as long as the slowest call under way, so a
request that hangs delays the error of its statement until the request returns or times out. A
dropped statement cannot wait. There the call under way deletes its own file when it returns.

The tests fail or hang every storage call of each statement in turn, 4,115 calls in 106 cases, and
compare the folder and the rows after each one.

### A commit that landed

A write attempt kept every path it had recorded until the statement ended. A statement that commits
twice in one attempt, and whose second commit the catalog refuses, then deleted the files of the
first commit: its manifest list, manifests and data files, which a snapshot names. Since December 23
a commit that lands tells the attempt, which forgets the paths recorded until then and records the
files of the next commit afresh. A refused second commit deletes only its own files. A statement
that fails after a landed commit keeps that commit's files. The tests in
`vendor/iceberg-rust/crates/txn/src/transaction/landed_commit_tests.rs` fail without the change:
the first commit's manifest list is gone, and a file of the refused commit stays.

### The row-level commit parity of December 23

[#1677](../design/row-level-commit-parity-2026-12-22.md) changes what a statement that changes
nothing commits, the operation label, and the order of rows in a copy-on-write rewrite of a file
written before an upgrade. The repository's probe ran on release builds: the base wheel of
`04e1841b5` and a release build of the branch at `e43f0e801`. Each did three rounds of
`probe_dml.py --reps 1 --cpus 16`, alternating, on the 15-million-row table. The host was not
quiet: its one-minute load was 34 to 51 on 64 processors during the runs. Medians of three, in
seconds:

| Layout | Statement | Base | Head | Head / base | Files added, removed, delete files |
|---|---|---:|---:|---:|---|
| Copy-on-write, version 2 | MERGE | 16.2 | 15.3 | 0.94 | 15, 15, 0 on both |
| | DELETE | 12.0 | 11.8 | 0.98 | 15, 15, 0 on both |
| | UPDATE | 12.9 | 12.6 | 0.98 | 15, 15, 0 on both |
| Merge-on-read, version 2 | MERGE | 4.17 | 3.98 | 0.96 | 4, 0, 15 on both |
| | DELETE | 0.38 | 0.37 | 0.98 | 0, 0, 15 on both |
| | UPDATE | 1.28 | 1.15 | 0.90 | 4, 0, 15 on both |

- The two builds are level. The head is not slower on any statement. Every difference between
  the medians is smaller than the spread of one build's three runs, for example merge-on-read
  UPDATE: 0.13 against 1.14 to 1.63 seconds for the head.
- The answers are the same on both builds and in every round: count, sums and keys.
- The labels are the same too: every statement changes rows, so none takes the empty commit.
- The times are higher than in the table above because of the load, not the build. The base ran in
  the same rounds.
- The golden baseline that the first check below calls for replacing was replaced on December 23
  ([golden metadata](../cutover/golden-metadata-2026-12-22.md#the-baseline-of-december-23)).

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
