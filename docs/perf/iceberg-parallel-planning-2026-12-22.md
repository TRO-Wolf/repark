# Scan planning on every processor, December 22, 2026

Planning a scan of a table with many manifests ran on one processor. This document measures where
the time goes, then gives the design that spreads the work over the planning limit of processors,
and then the numbers after the change.

| Item | Value |
|---|---|
| Base | `04e1841b5` on `staging` |
| Base wheel | release profile, `repark-1.5.13-cp312-abi3-manylinux_2_39_x86_64.whl`, SHA-256 `3ed9e292e5bf892c5b3870c71ab0fbacde5ebefd0f50e9027c4d6b133dc9bd79` |
| Host | AMD Ryzen Threadripper 3970X, 32 cores, 64 hardware threads, local NVMe, shared with two other lanes and the owner |
| Processors | 0 to 15 by affinity (one hardware thread of sixteen cores). The one-minute load is beside every run |
| Beds | [gen_manifests.py](../../python/repark-parity/bench/icescan/gen_manifests.py): 1, 10, 1,000 and 10,000 manifests of ten data files each, one partition per manifest |

## 1. Stage split before the change

Measured on a release-profile build of the base with temporary counters. The counters were
compiled in for this measurement only and are not part of any commit. They timed each stage of
`TableScan::plan_files`, `plan_tasks` and `plan_partition_work` with `Instant`, summed over all
manifests and entries, and printed the sums when `plan_partition_work` returned. A separate read of
each manifest's bytes, taken just before the real load, gives the read time. The decode is the real
load, which reads the bytes again and decodes them, minus that read.

The query is the one of `plan_cells.py` (`SELECT count(*) FROM bed`, and `... WHERE id = -1` for
`prune_files`) through a session on sixteen processors. Each row is the fastest of five warm
repeats in one process. The table is loaded by location before each repeat.

| Stage, milliseconds | `count_all`, 1,000 | `count_all`, 10,000 | `prune_files`, 1,000 | `prune_files`, 10,000 |
|---|---:|---:|---:|---:|
| Load the table by location (outside the query) | 19.2 | 28.2 | 14.5 | 28.6 |
| Read the manifest list and decode it | 3.4 | 21.8 | 3.0 | 149.7 |
| Prune manifests by partition summary | 0.7 | 3.5 | 2.3 | 27.4 |
| Read manifest bytes | 14.8 | 130.6 | 20.9 | 204.7 |
| Decode manifests | 554.0 | 4,924.5 | 847.4 | 8,217.4 |
| Copy entries out of the manifest cache | 30.6 | 333.4 | 41.6 | 488.7 |
| Build entry contexts | 0.8 | 7.4 | 3.8 | 23.0 |
| Evaluate entries (partition and metrics) | 1.6 | 10.6 | 8.1 | 49.6 |
| Build tasks (delete lookup, residual) | 17.2 | 108.0 | 0 | 0 |
| Hops between the manifest task and the entry task | 7.5 | 59.3 | 24.5 | 168.0 |
| `plan_files`, call to last task | 611.8 | 5,480.5 | 943.5 | 9,278.9 |
| Split and bin-pack in `plan_tasks` | 6.2 | 34.6 | 0 | 0 |
| Rest of the query (DataFusion, assignment, count) | 11.0 | 27.7 | 8.2 | 6.7 |
| **Query wall** | **629.0** | **5,542.9** | **951.7** | **9,285.6** |
| Process user time in the query | 646.9 | 5,806.2 | 889.4 | 8,987.2 |
| Process system time in the query | 90.8 | 455.3 | 93.8 | 388.6 |
| One-minute load | 18.7 | 17.6 | 18.1 | 18.0 |

How to read it:

- The entry task evaluates entries and builds tasks while the manifest task reads and decodes the
  next manifests, so those two rows overlap the decode and are not part of the wall. The hop row is
  the wall of the manifest task minus the work it did: the time it waited to hand entries on.
- User time equals the wall. One processor does the work while fifteen wait.
- **Decoding manifests is 88 % of the wall** of `count_all` and 89 % of `prune_files`. Reading the
  bytes is 2 to 3 %. The local file system reads with `std::fs::read` inside the future, so even the
  reads did not overlap. Evaluating entries and building tasks is 2 % for `count_all` and under 1 %
  for `prune_files`.
- The decode of a manifest of ten entries took 0.49 to 0.86 ms in these runs. The spread follows
  the load of the host: repeats of the same cell alternated between both values, and the two cells
  do not differ when run alternately.
- The manifest-list row of `prune_files` on 10,000 manifests is 149.7 ms in the fastest repeat and
  21 to 28 ms in four of the other five. The difference is load, not work.

Parallel share. Everything per manifest can run in parallel: reading, decoding, copying out of the
cache, entry contexts, evaluation and task building. What stays serial is loading the table, the
manifest list, manifest pruning, the hand-off of tasks to the consumer, splitting and bin packing,
and the rest of the query.

| Cell | Serial (ms) | Per manifest, parallel (ms) | Parallel share | Expected at 16 processors (ms) |
|---|---:|---:|---:|---:|
| `count_all`, 1,000 | 29 | 600 | 95 % | 29 + 600 / 16 = 67, plus the load of 19 |
| `count_all`, 10,000 | 147 | 5,396 | 97 % | 147 + 5,396 / 16 = 484, plus the load of 28 |
| `prune_files`, 1,000 | 38 | 914 | 96 % | 38 + 914 / 16 = 95, plus the load of 15 |
| `prune_files`, 10,000 | 352 | 8,934 | 96 % | 352 + 8,934 / 16 = 910, plus the load of 29 |

The share is far above the 70 % the brief sets, so the targets are reachable on paper. The serial
part on 10,000 manifests is 150 to 350 ms, and the hop row is the largest piece of it that the
change can remove.

### Before, on the base wheel

`plan_cells.py` on the base wheel, processors 0 to 15. Each run is one process with five warm
repeats; the cell reports their median. The table gives the smallest median of five runs.

| Cell | Manifests | Smallest median of five runs (ms) | One-minute load of that run |
|---|---:|---:|---:|
| `count_all` | 1 | 5.4 | 38.2 |
| `count_all` | 10 | 12.2 | 38.2 |
| `count_all` | 1,000 | 625.7 | 38.2 |
| `count_all` | 10,000 | 5,908.7 | 44.7 |
| `prune_files` | 10,000 | 9,251.7 | 56.0 |

The host was busy: the one-minute load was 38 to 57 during these runs, against 3 to 4 in the
measurement the brief quotes (932, 7,831 and 8,687 ms on the published 1.5.13 wheel). Section 3
repeats this table at the end.

User time of `prune_files` on 10,000 manifests, three passes (`--reps 2`, `/usr/bin/time`): wall
30.19 s, user 27.63 s, system 1.60 s, one-minute load 43.4.

```sh
python python/repark-parity/bench/icescan/gen_manifests.py --out beds --manifests 1 10 1000 10000
taskset -c 0-15 python python/repark-parity/bench/icescan/plan_cells.py --engine repark \
  --cell count_all --bed beds/m1000 --reps 5 --cpus 16
/usr/bin/time -f "wall %e user %U sys %S" taskset -c 0-15 python \
  python/repark-parity/bench/icescan/plan_cells.py --engine repark --cell prune_files \
  --bed beds/m10000 --reps 2 --cpus 16
```

## 2. Design

### What runs where

`TableScan::plan_files` keeps its signature and its first steps: the scan event, the manifest
list, the metrics counters and manifest pruning by partition summary. Pruning yields one
`ManifestScope` per surviving manifest, in the order of today's plan: delete manifests first, then
data manifests, each group in manifest-list order. The new module
`vendor/iceberg-rust/crates/scan/src/scan/plan_stream.rs` turns that list into the stream:

1. **One task per manifest.** A job reads one manifest, decodes it, builds its entry contexts and
   evaluates every entry. A delete manifest yields its delete contexts. A data manifest yields
   its file scan tasks, each with its deletes and residual. The job is spawned on the runtime, so
   different manifests decode on different worker threads.
2. **A gate of `L` permits.** `L` is the planning limit below. A job takes a permit from a fair
   semaphore before it reads and keeps it until its result is ready, so at most `L` manifests are
   read, decoded and evaluated at a time. A finished job hands its permit straight to the next
   waiting job, without a round trip through the consumer.
3. **An ordered window of `4L` jobs.** The stream takes results in manifest order, as
   `buffered(4L)` does, and starts a new job only when it takes one. Up to `4L` jobs exist at
   once: at most `L` of them run, the rest wait for a permit or hold a finished result until its
   turn. The next section says why the window is wider than the gate.
4. **The delete index is fed in order.** When the stream takes the result of a delete manifest,
   it sends that manifest's delete contexts into the index channel. After the last delete manifest
   it closes the channel, and the index publishes. With no delete manifest the channel closes when
   the stream is built.
5. **A data job starts after the last delete manifest is fed.** It waits for that before it takes
   a permit, then evaluates its entries in order and asks the index for each survivor's deletes.
   The index publishes from its own task once the channel is closed, without a permit. So a job
   that holds a permit never waits for another job, and the gate cannot deadlock. Without this
   rule, at limit 1 a data job could take the only permit and wait for the index while a delete
   manifest waits for the permit. The test suite finds that deadlock if the wait is removed.
6. **The stream yields each data manifest's tasks in entry order,** then moves to the next.

No extra task drives the stream. The consumer's polls move it, so a slow consumer slows planning.

### Why the window is wider than the gate

The first build of this design had a window of `L` jobs and no gate. Each worker then held one
job. When a job finished before the head of the window, its result waited, and its worker had
nothing to do until the head finished and the consumer took it. On this shared host, where other
processes preempt the workers, that idle time was about a third of the planning time.

The table times `plan_files` alone, collected to the end, on the 10,000 and 1,000 manifest beds:
a release build of the scan crate's tests with a temporary benchmark that loads the bed through
`StaticTable` and plans it on a 16-worker runtime, processors 0 to 15, fastest median of three
rounds of five warm repeats. The window was read from an environment variable for this measurement
only. The benchmark is not part of any commit.

| Window | Permits | count_all 1,000 (ms) | count_all 10,000 (ms) | prune_files 10,000 (ms) | Load |
|---|---|---:|---:|---:|---|
| `L` = 16 | none | 122.7 | 1,298.6 | 1,244.5 | 15.6 to 20.5 |
| 32 | none | 95.3 | 1,057.5 | | 15.6 to 20.5 |
| 64 | none | 92.2 | 931.4 | 918.7 | 15.6 to 20.5 |
| 128 | none | 79.0 | 858.6 | | 15.6 to 20.5 |
| `1L` | 16 | 127.1 | 1,290.3 | 1,303.0 | 16.9 to 23.1 |
| `2L` | 16 | 95.7 | 1,068.4 | 1,090.8 | 16.9 to 23.1 |
| `4L` | 16 | 86.1 | 918.7 | 906.2 | 16.9 to 23.1 |
| `8L` | 16 | 81.3 | 873.2 | 844.5 | 16.9 to 23.1 |

Rows without a gate had two rounds of prune_files. A window of `4L` takes most of the gain. `8L`
takes about 5 % more and lets twice as many finished results wait, so the window is `4L`.

### Why spawned tasks and not the blocking pool

The read and the decode are one call, `ManifestFile::load_manifest_parts_with_schema_fallback`
through the manifest cache. That call is async and lives in the format crate, which package I6
replaces, so it cannot be split into an I/O half and a CPU half here. A spawned task runs the whole
call on a runtime worker. A decode of a manifest of ten entries takes about 0.5 ms, a size a
runtime worker can take between two awaits. The blocking pool would need a `block_on` inside a
blocking thread for the async call, and its threads (up to 512) are not bounded by processors.

### The planning limit

`L = max(1, min(manifest-file limit, manifest-entry limit))`, the number of permits. The window is
`4L`.

| Limit | Set by | Default | Effect on planning |
|---|---|---|---|
| manifest files | `TableScanBuilder::with_concurrency_limit(n)` only | the number of processors the process may use (`std::thread::available_parallelism`, which follows the affinity mask) | bounds `L` |
| manifest entries | `with_concurrency_limit(n)`, `with_manifest_entry_concurrency_limit(n)` | the same | bounds `L` |
| data files | `with_concurrency_limit(n)`, `with_data_file_concurrency_limit(n)` | the same | none: it bounds data-file reads |

The jobs run on the runtime's workers, so planning uses at most `min(L, workers)` processors. The
Python binding builds one multi-thread runtime with the default worker count, the number of
processors the process may use. A limit of `usize::MAX` is taken as the semaphore's maximum.

Where a RePark user sets it:

- **A read** (`SELECT`, the source of `INSERT ... SELECT`, `CREATE TABLE ... AS SELECT`, counts)
  plans through `IcebergTableScan::plan`, which sets none of the planning limits. The limit is the
  number of processors the process may use. `iceberg.data_file_concurrency` and
  `spark.sql.shuffle.partitions` reach only `with_data_file_concurrency_limit`.
- **The target scan of `MERGE`, `DELETE` and `UPDATE`** (`TargetScanStream`) passes
  `repark.scan.concurrency-limit` to `with_concurrency_limit`, so that setting is the planning
  limit there. Unset, the limit is the number of processors. The golden recorder sets it to 1.
- Nothing in RePark calls `with_manifest_entry_concurrency_limit`.

### Memory

The gate and the window bound everything planning holds: at most `L` manifests are decoded at a
time, and the results of at most `4L` manifests wait to be taken. A job that waits for a permit
holds only its manifest's description. Each result is one manifest's tasks, so the bound is `L`
decoded manifests plus `4L` manifests' tasks. No channel is unbounded. The delete index still holds
every delete file, as before. `plan_tasks` still collects every task before it bin-packs, as
before: bin packing is out of scope.

### Order

**Rule: at every limit the stream has exactly the order it has at limit 1** — data manifests in
manifest-list order, entries in manifest order. Each task's deletes come from an index fed in that
same order, so their order is that of limit 1 too.

Today the order at limit 1 is that order, and at a higher limit it is the order in which reads and
decodes happen to finish. What depends on it:

| Caller | What the order decides | Observable |
|---|---|---|
| `IcebergTableScan::plan` → `plan_partition_work` → `plan_tasks` | bin packing with a lookback of 10 is order-sensitive, and groups go round-robin to partitions. That decides which partition reads which files | row order of a query without `ORDER BY`, the rows a `LIMIT` without `ORDER BY` returns, the files and the version 3 row ids an `INSERT ... SELECT` or `CREATE TABLE ... AS SELECT` writes |
| `file_groups.rs`, copy-on-write `DELETE` and `UPDATE` | tasks are cut into groups by cumulative size in stream order | which files are rewritten together, so the files the statement writes |
| `TargetScanStream` (`MERGE`, row-level `DELETE` and `UPDATE`) | the order the target files are read | the files written and the row order inside them |
| `TableScan::to_arrow`, `to_arrow_with_file_partitions`, `lineage_columns.rs` | the order files are handed to the reader | row order of the result |
| `rewrite_data_files_branch.rs`, `partition_key_audit.rs` | candidate list order | the grouping of a rewrite on a branch; which offending file an audit names first |
| `count`, `exact_table_row_count`, the tests in `append.rs` and `position_delete_batch.rs`, `window.rs` (sorts by path) | nothing | no |

With the rule none of these depends on scheduling any more. That is stricter than Java, whose
`ParallelIterable` returns tasks in completion order.

Not covered by the rule: the data reader (`ArrowReader` with a data-file limit above 1,
`try_buffer_unordered` and `try_flatten_unordered` in `read/src/arrow/reader.rs`), the merge of
partitions and the writers interleave rows of several files by completion. The rule removes the
planner's share of run-to-run differences, not theirs.

**SVC-SELF-READ-ORDER stays.** In `INSERT INTO t SELECT ... FROM t` on a version 3 table, the new
rows get their `_row_id` in the order the writer receives them. With the plan fixed, that order
still depends on which data file the reader finishes first. The rule removes one cause of the
finding, not the finding.

### Errors

A job that fails records its position, and no new job starts after it. A job behind that position
that is still waiting for a permit skips its read: the stream stops at the earlier error, so its
result would never be taken. The stream still takes the results before the failed position in
order, so it yields exactly the tasks that limit 1 yields before that manifest, then the error,
then ends. If several manifests fail, the error of the first
in manifest order is the one reported, the same as at limit 1. On the error the stream drops its
window, which aborts every job still running.

A delete manifest that fails before the index is complete marks the index failed while the
stream still holds the index channel, and only then drops the channel, so the index can never
publish a partial delete set. A data task is only ever built after the last delete manifest was
fed, so when any delete manifest fails no data task reaches the caller.

### Cancellation

Each job holds an abort handle, and the window holds the jobs. Dropping the stream drops the
window, which aborts every job: a job that has not started never reads, and a job inside a read
stops at its next poll. If the stream is dropped before the delete index is complete, it marks the
index failed first, for the same reason as above. The index's own populate task then ends with its
channel. No task outlives the stream. Before this change, the three planning tasks were detached
and stopped only when a send to a closed channel failed, so a read already started ran to its end.

### What is taken from Iceberg Java

`ManifestGroup.planFiles` builds the delete index first, on a thread pool, and then plans data
manifests through `ParallelIterable`: one task per manifest, on the worker pool, whose size defaults
to the number of processors. Since 1.6 the queue between them is bounded and a task that finds it
full yields; `close()` cancels the outstanding tasks, and the first task failure is rethrown to the
consumer.

Taken: one task per manifest as the unit of work, the processor count as the default, a bound on
what waits for the consumer, cancellation of the rest on close or on the first failure, and the
barrier before data manifests: a data manifest starts after the last delete manifest is fed. Not
taken: Java's completion order (see the rule above).

### The earlier per-entry spawn

`incremental.rs` records that "a nested per-entry `spawn` added overhead but no parallelism past
the limit". The measurement in section 1 says why: the decode is 88 % of the wall and happens
before any entry exists, inside the one task that fetched the manifest. Spawning per entry could
only spread the evaluation, which is 1 to 2 % of the wall, at a cost of one spawn per microsecond
of work. This design spawns per manifest, about 0.5 ms of work per spawn, and moves the decode
into the spawned task.

### Small tables

A table with one manifest spawns one job and no driver, and its job takes a permit at once. Before, the same plan spawned three tasks
and passed every entry through two channels. Section 3 measures one and ten manifests.

### Still planned on one processor

The incremental append and changelog scans in `incremental.rs`, the metadata tables under
`inspect/`, and `PlanContext::try_for_each_data_file` keep their own pipelines. They share the
manifest pruning that this change moves into `ManifestScope`, not the planner.

## 3. After the change

| Item | Value |
|---|---|
| Commit | `36377a235` |
| Wheel | release profile, `repark-1.5.13-cp312-abi3-manylinux_2_39_x86_64.whl`, SHA-256 `6bd9516e041d5755204d9a3c880878cdbe315c18c0e1b6f098d490c2c29ae1bd` |
| Processors, beds, runs | as in section 1: processors 0 to 15, five runs of five warm repeats, smallest median |

### Targets

Two rounds. The first ran right after the build. The repeat ran at the end, base and after back to
back. The one-minute load of the run is in brackets.

| Cell | Manifests | Base, first (ms) | After, first (ms) | Base, repeat (ms) | After, repeat (ms) | Target | Met |
|---|---:|---:|---:|---:|---:|---|---|
| `count_all` | 1 | 5.4 (38.2) | 4.4 (36.8) | 4.9 (35.6) | 4.5 (38.2) | within 5 % of base | yes |
| `count_all` | 10 | 12.2 (38.2) | 7.2 (36.8) | 13.2 (35.6) | 6.9 (38.2) | within 5 % of base | yes |
| `count_all` | 1,000 | 625.7 (38.2) | 96.0 (38.7) | 861.5 (36.1) | 95.8 (38.5) | at most 150 | yes |
| `count_all` | 10,000 | 5,908.7 (44.7) | 787.0 (41.3) | 5,856.5 (33.8) | 949.7 (41.3) | at most 1,000 | yes |
| `prune_files` | 10,000 | 9,251.7 (56.0) | 775.4 (42.2) | 8,954.8 (37.9) | 808.2 (41.0) | at most 1,100 | yes |

`count_all` on 10,000 manifests met its target by 5 % in the repeat, at a load of 41. On this host
the margin depends on the load: at one sample during these runs, 9.2 of the 16 processors were idle.

User time of `prune_files` on 10,000 manifests, three passes:

| Round | Wall (s) | User (s) | System (s) | Load | User, after over base |
|---|---:|---:|---:|---:|---:|
| Base, first | 30.19 | 27.63 | 1.60 | 43.4 | |
| After, first | 2.70 | 22.70 | 1.90 | 45.2 | 0.82 |
| Base, repeat | 28.13 | 26.88 | 1.59 | 38.4 | |
| After, repeat | 2.97 | 22.54 | 1.40 | 45.4 | 0.84 |

The target is at most 1.3 times base: met in both rounds.

The first build of the design (a window of `L` and no gate, section 2) measured 6.2, 7.6, 130.6,
1,311.8 and 1,809.4 ms for the five rows, at a load of 35 to 51, and missed the two targets on
10,000 manifests. Its numbers are kept here because they led to the gate.

### Scaling

`plan_cells.py --cpus n` keeps the process on the first `n` of processors 0 to 15 before it
imports RePark, so the runtime has `n` workers and the planning limit defaults to `n`.

| Processors | `count_all` 1,000 (ms) | `count_all` 10,000 (ms) | `prune_files` 10,000 (ms) | Load |
|---|---:|---:|---:|---|
| 1, base | 617.3 | 6,122.2 | 5,383.8 | 33.4 to 42.6 |
| 1 | 534.9 | 5,299.0 | 5,420.7 | 33.7 to 48.6 |
| 2 | 304.6 | 2,745.4 | 2,669.8 | 38.4 to 46.8 |
| 4 | 170.0 | 1,516.6 | 1,413.7 | 34.3 to 35.0 |
| 8 | 123.8 | 1,003.8 | 929.7 | 34.0 to 38.1 |
| 16 | 96.0 | 850.5 | 723.4 | 35.8 to 42.5 |

At 16 processors the plan takes 1/5.6, 1/6.2 and 1/7.5 of its one-processor time. On one processor
the new planner is 13 % faster than base for `count_all` and within 1 % of it for `prune_files`.
Base plans `prune_files` faster on one processor than on sixteen (5,383.8 against 8,954.8 to
9,251.7 ms); I did not find the cause, and it does not apply after the change.

### Commands

```sh
taskset -c 0-15 python python/repark-parity/bench/icescan/plan_cells.py --engine repark \
  --cell count_all --bed beds/m10000 --reps 5 --cpus 16
taskset -c 0-15 python python/repark-parity/bench/icescan/plan_cells.py --engine repark \
  --cell prune_files --bed beds/m10000 --reps 5 --cpus 4
/usr/bin/time -f "wall %e user %U sys %S" taskset -c 0-15 python \
  python/repark-parity/bench/icescan/plan_cells.py --engine repark --cell prune_files \
  --bed beds/m10000 --reps 2 --cpus 16
```

Each cell ran five times per round, one process per run, with the one-minute load read just
before it.
