# A facade shard that hangs names its test and ends in minutes, 24 December 2026

Brief CI3. Two hosted `wheel-ci` rounds of facade shard 1 hung until GitHub cancelled them at
45 minutes, and neither log said which test was running. This note records the cause, the
product fix, the guard that now names and ends a hung test, how to read the guard's output,
and the limits with the durations they come from.

## The sightings

| Smoke run | Job | Merge | Results in the log | End |
|---|---|---|---|---|
| 51438415397 | 158950027984 | `0261ff5f7` into `a29524b2b` | 4,320 | cancelled at 45 min, 5 orphaned python processes |
| 51500956850 | 159162229037 | `56aee269c` into `9ec052812` | 4,320 | cancelled at 45 min, 5 orphaned python processes |
| 51508957925 (green) | 159188799607 | `5f887fbcd` | 4,344 | passed |

The log of a cancelled job shows only complete progress lines of 72 results, so up to 23
results after the 4,320th can sit in an unflushed partial line. The count does not place
the hang. Under `--dist loadgroup` xdist never hands a hung worker's pending groups to
another worker, so the other three workers drain the rest of the queue and the log stops at
about 99 % wherever the hang is. The 145 tests of the `round_double_exact_1` fixture group
had reported in both sightings, so the hang was not behind that fixture.

## The cause

Facade shard 1 holds `python/repark/tests/perf/test_t2_spill_reach.py`. Its
`test_hash_join_is_pinned_as_resources_exhausted` joins two one-million-row views on an
`md5` key in a 16 MiB fair spill pool with two target partitions and 8,192-row batches, and
expects the typed `Resources exhausted` refusal. The card FAIR-POOL-HANG-1 of 22 October
2026 records the same module hanging inside `to_arrow` under a small pool, and an earlier
shard-1 log stopped at 99 % on 27 November.

The hang reproduces on this machine with the hosted wheels of both sightings. Running the
module alone in a fresh process, 3 of 77 runs hung, each time in that test. In every hang
all threads sleep and their CPU ticks do not move over ten seconds. The main thread waits in
the native library with the interpreter lock released:

```text
DataFrame.to_arrow (repark/spark/dataframe/core.py:3239)
  pyarrow RecordBatchReader.read_all
  arrow_array::ffi_stream::get_next
  _native::arrow_export::StreamingBatchReader::next
  _native::fence::fence_stream_poll
  pyo3::marker::Python::detach
  tokio::runtime::Runtime::block_on
  tokio::runtime::park::CachedParkThread::block_on
  std::sys::sync::condvar::futex::Condvar::wait
```

Of the sixteen `tokio-rt-worker` threads, fifteen are parked in
`tokio::runtime::scheduler::multi_thread::park::Inner::park_condvar` and one waits in
`epoll_wait` with no timeout, as the I/O driver; the remaining threads are idle allocator
and BLAS threads. No task is runnable, so this is a lost wake-up inside the engine, not a
slow query.

The physical plan is a partitioned `HashJoinExec` whose inputs are hash `RepartitionExec`
nodes with two inputs each, over round-robin `RepartitionExec` nodes over `LazyMemoryExec`.
This is issue 24883 of apache/datafusion, "RepartitionExec deadlocks under a memory limit
when its spill pool holds two open files". Without preserved order, every input task
of a hash `RepartitionExec` shares one spill pool per output partition. When two inputs
spill at once the pool holds two open files. The reader reads only the head file and parks
when it has read every batch written so far but the file is not finished, while the batch
it needs sits in the newer file. The distributor gate closes once every channel holds data,
so the writers park as well and nothing wakes the reader.

The upstream fix is pull request 24891, merged to `main` on 4 September 2026. Its backport
to `branch-55`, pull request 28103, merged on 10 December 2026 and is in no release yet.
`branch-54` has no change to `spill_pool.rs` after 17 July 2026, so DataFusion 54.1.0,
which RePark uses, and 54.2.0 both carry the bug.

### What changes the hang

A loop of the same join, eight processes of twenty attempts each on the hosted wheel of the
second sighting:

| Setting | Processes that hung | Attempt time, median and max |
|---|---|---|
| defaults | 7 of 8, at attempts 1 to 6 | 0.23 s, 3.0 s |
| `datafusion.optimizer.enable_round_robin_repartition = false` | 0 of 8 (160 attempts) | 0.21 s, 2.2 s |
| `datafusion.execution.max_spill_file_size_bytes = 0` | 0 of 8 (160 attempts) | 0.9 s, 10.0 s |

Every attempt that ended returned the typed `Resources exhausted` refusal. Turning off
round-robin repartition leaves one writer per spill pool only when the source has a single
partition, so it is not a general cure. With a maximum spill file size of zero, each
spilled batch is its own file and is finished inside the same synchronous `push_batch`
call, so the reader never waits on an unfinished head file. Only `RepartitionExec` reads
that option.

## The fix

`apply_df_54_1_config_guards` in `crates/repark-core/src/session/df_guards.rs` now sets
`datafusion.execution.max_spill_file_size_bytes` to 0 in the core session defaults, beside
the two optimizer guards already there, so every door and every session gets it. An
explicit `datafusion.execution.max_spill_file_size_bytes` from the user still wins, and
brings the hang back; whether to refuse such a key is an owner decision.

Two tests in `crates/repark-core/src/session/tests/df_guard.rs` pin it.
`bare_session_writes_one_spill_file_per_repartition_batch` reads the default back.
`a_grouped_count_distinct_spilling_from_two_repartition_inputs_never_hangs` follows the
upstream regression test: a RePark session with a 4 MiB fair pool, two target partitions
and 64-row batches runs `SELECT g, count(DISTINCT trace_id) FROM ... GROUP BY g` over
40,000 rows twelve times on an eight-worker runtime. An attempt must return its 13 rows or
the typed `Resources exhausted` refusal within 20 s, and at least one attempt must spill in
a `RepartitionExec`, so the test cannot pass by missing the spill path.

| Tree | Pin | Grouped count distinct |
|---|---|---|
| without the guard | fails: 134217728, not 0 | fails: attempt 1 made no progress for 20 s, after 4 repartition spills |
| with the guard | passes | passes: 12 attempts, about 90 ms each, about 560 repartition spills each |

The hash join of the sightings did not hang in this test binary: its build side ran out of
memory before the repartition spilled, in all 112 attempts on runtimes of 4 and 16
workers. The same plan hung through the Spark door of the hosted wheel (the table above),
so the timing of the native session differs, and the test uses the upstream statement,
which hangs on its first attempt.

With the guard, 200 runs of the grouped count distinct on an ext4 disk and 200 on tmpfs,
eight at a time, all passed: on disk in 6.65 s at the median and 14.69 s at most,
on tmpfs in 1.81 s and 2.01 s. Every spilled batch now creates and deletes a file, which
is what the disk numbers pay for.

### What a user could hang with

Any statement whose plan holds a hash `RepartitionExec` with at least two input partitions
that spills under the fair pool: a `GROUP BY`, `COUNT(DISTINCT ...)`, `DISTINCT`, a
partitioned hash join, or a window or set operation planned over a hash repartition, through
the native SQL door, the Spark SQL door or the DataFrame API, under any action that runs the
plan (`collect`, `to_arrow`, `toPandas`, `count`, a write). The pool is bounded by default
and sized from the machine's memory, so the hang needs a query whose repartition buffers
outgrow it. The statement then never returns and uses no CPU.

## The guard

`python/repark-parity/src/repark_parity/_hang_guard.py` is a pytest plugin loaded with
`-p repark_parity._hang_guard`. It works with pytest-timeout and does not replace it.

1. In each test process the plugin registers `faulthandler` on `SIGUSR1`, which prints every
   thread's Python stack without needing the interpreter lock, and lets its parent trace it
   with `prctl(PR_SET_PTRACER)`, since hosted runners set `ptrace_scope` to 1.
2. When pytest-timeout arms its timer for a test, the worker writes its pid, deadline, limit
   and test id to a state file in a directory the controller made. The deadline is the
   limit plus 30 s of grace. It also arms `faulthandler.dump_traceback_later` at the limit
   plus 90 s with `exit=True`, a backstop that needs no other process.
3. A thread in the xdist controller reads the state files every second. Once a worker is
   past its deadline it prints a banner naming the worker, the pid and the test, sends
   `SIGUSR1` for the Python stacks, runs `py-spy dump --native` (or `gdb` when py-spy is
   missing) for the native stacks, and kills the worker. xdist then reports the test as
   failed with "worker 'gwN' crashed while running '<test id>'" and the session goes on.
4. If no worker is in a test, the session has not finished, and nothing has started or
   ended for 120 s since the last test or the last kill, the controller prints its own
   stacks and every worker's, kills the workers and ends pytest with status 3.
5. A test is never run again. Under `--dist loadgroup`, `loadscope` or `loadfile`, xdist
   puts a crashed worker's unfinished work unit back in the queue with the crashed test
   still in it, so another worker would run the hang a second time. The controller
   writes each test it ends to `ended.tsv` in its directory before the kill, and a
   worker fails the setup of a test listed there instead of running it. The test then
   shows twice in the summary, once as the crash and once as an error at setup, and
   neither its body nor its fixtures run again.

pytest-timeout's own `SIGALRM` still fires first. It ends a test that is stuck in Python
or in a native call that returns on a signal. The guard is for the rest: a native wait
that holds the interpreter lock, or one that loops on `EINTR`.

The worker keeps its state file open and overwrites one 4,096-byte record with `pwrite`,
about 5 µs a test; two `write_text` calls cost 140 to 450 µs on ext4. 7,000 trivial tests
under four workers took 5.20 s with the guard and 4.28 s without it (medians of five,
interleaved, on this machine), about 0.5 ms a test a worker. A facade test takes about
0.13 s on average, so the guard adds about a second to a shard.

### Reading its output

A hung test shows these lines in the job log, in this order:

```text
hang-guard: gw2 (pid 4242) is still running tests/x.py::test_y 30 s after its 240 s limit; its Python stacks, its native stacks, then its end follow
Thread 0x... (most recent call first):            <- faulthandler, every Python thread
hang-guard: <py-spy path> dump --native --pid 4242
Thread 4242 (idle): "MainThread"                   <- py-spy, Python and native frames
hang-guard: killed gw2 (pid 4242) in tests/x.py::test_y
[gw2] node down: Not properly terminated
FAILED tests/x.py::test_y - worker 'gw2' crashed while running 'tests/x.py::test_y'
ERROR tests/x.py::test_y - Failed: hang-guard: this test hung on gw2, the guard ended it and it is not run again
```

The `ERROR` line appears only when xdist handed the test out again.

Search the log for `hang-guard:`. The banner names the test; the native dump shows where
the engine waits. py-spy shows native frames for threads that run Python; a `tokio` worker
appears only in a `gdb` dump. A stall outside every test prints `hang-guard: no test has
started or ended for N s` and ends with `hang-guard: pytest ends with status 3 after a
stall`. Without xdist, as in the dbt job, there is no controller, and the backstop prints
`Timeout (0:05:30)!` with every thread's Python stack and ends the process.

## The limits and their sources

The durations come from the last 20 green ten-shard smoke rounds before this change (runs
51463019330 to 51508957925, 200 shard logs).

| Measure | Median | Max |
|---|---|---|
| pytest step, slowest shard (0) | 207 s | 268 s |
| pytest step, all shards | | 268 s |
| facade job, all shards | | 293 s |
| setup of the `round_double_exact_1` module fixture | 145 s | 202 s |
| `test_deep_filter_chain_crash_1.py::test_union_past_plan_cap_answers` | 103 s | 151 s |
| `test_extract_field_aliases_1.py` `[UTC-false-sql]` | 97 s | 131 s |
| `test_filter_past_plan_cap_refuses_clean` | | 84 s |
| every other test | | at most 65 s |

- **Per test, 240 s** on the command line of each pytest job. That is 1.6 times the slowest
  test (151 s). A hang is named and ended at 240 + 30 = 270 s, and the backstop ends it at
  330 s if the controller cannot. The ini default of 1,200 s stays for local runs.
- **`test_round_double_exact_1.py`, 420 s** by a module mark, since its module fixture
  measured 202 s at most and pytest-timeout counts setup against the first test. A mark
  wins over the command line, which wins over the ini.
- **`test_write_spine_1_doors.py`** loses its two `timeout(900)` marks. CI measured 13.4 s
  and 2.8 s for them, and the marks would have let a hang there run for 15 minutes.
- **The pytest step, 10 minutes**, 2.2 times the slowest green step, and **the facade job,
  12 minutes**, 2.5 times the slowest green job. A hang under the guard ends its test at
  about 4.5 minutes and its shard soon after; the step limit ends anything the guard
  misses.

The report step "facade test times" runs whenever the pytest step ran, and fails the job
with `Shard N left no readable JUnit report` when pytest did not finish, so a shard the
step limit ended is still red and says why. The gate job fails when any facade shard fails
or is cancelled, as before.

### The other pytest jobs

| Job | Guard | Per-test limit | Job or step limit |
|---|---|---|---|
| smoke, facade shards 0 to 9 | plugin with xdist controller, py-spy | 240 s, 420 s for `round_double_exact_1` | step 10 min, job 12 min |
| smoke, dbt adapter | plugin, backstop only (one process) | 240 s | job limit unchanged |
| CI `Python`, parity-harness tests | plugin with xdist controller; no py-spy, so native stacks only where `gdb` is installed | 240 s | job limit unchanged |
| `make py-test` | same command as the CI job | 240 s | none |
| smoke, example coverage | none: a script, not pytest | none | job limit unchanged |
| parity-live, aws-acceptance | unchanged | ini 1,200 s | unchanged |

The measured step times were 30 to 40 s for the dbt adapter, 35 to 55 s for the parity
harness and 100 to 140 s for example coverage.

## Proof on CI

### Planted hangs

Scratch pull request #1700 planted two tests at the ends of facade shards 3 and 4. Each
calls `pthread_mutex_lock` twice on one mutex through `ctypes`, which never returns and
does not return on a signal either. Shard 3 called it through `ctypes.PyDLL`, holding the
interpreter lock, and shard 4 through `ctypes.CDLL`, releasing it. Three rounds were
needed, because the first two found two faults in the guard.

| Round | Smoke run | What happened |
|---|---|---|
| 1 | 51523850222 | Both hangs were named, dumped and killed. The stall rule then fired at once, because the idle workers' last state change was older than 120 s, and pytest ended with status 3 and no JUnit report. Fixed: the stall clock restarts at each kill. |
| 2 | 51527431464 | Both hangs were named, dumped and killed. xdist then handed the hung test to another worker, which hung in it again, and the step limit ended both shards at 10 minutes (jobs 10 min 35 s and 10 min 41 s). Fixed: a test the guard ended is never run again. |
| 3 | 51532718055 | Both hangs were named, dumped and killed, the copy xdist handed out again failed at setup without running, and pytest finished with its report. |

Round 3, shard 3 (job 159263603177, interpreter lock held):

```text
07:16:49.75 Current thread 0x00007f67d1915bc0 (most recent call first):
07:16:49.75   File ".../tests/session/test_ci3_planted_hang_holds_the_gil.py", line 8 in test_a_planted_native_hang_that_holds_the_interpreter_lock
07:16:49.76 hang-guard: gw2 (pid 2552) is still running tests/session/test_ci3_planted_hang_holds_the_gil.py::test_a_planted_native_hang_that_holds_the_interpreter_lock 30 s after its 240 s limit; its Python stacks, its native stacks, then its end follow
07:16:52.12 hang-guard: /tmp/wheeltest/bin/py-spy dump --native --pid 2552
07:16:52.12 Thread 2552 (idle): "MainThread"
07:16:52.12     pthread_mutex_lock (libc.so.6)
07:16:52.12     ffi_call (libffi.so.8.2.0)
07:16:52.12     test_a_planted_native_hang_that_holds_the_interpreter_lock (test_ci3_planted_hang_holds_the_gil.py:8)
07:16:52.13 hang-guard: killed gw2 (pid 2552) in tests/session/test_ci3_planted_hang_holds_the_gil.py::test_a_planted_native_hang_that_holds_the_interpreter_lock
07:16:56.21 hang-guard: this test hung on gw2, the guard ended it and it is not run again
07:16:56.35 1 failed, 5537 passed, 28 skipped, 113 xfailed, 15 warnings, 1 error in 472.80s (0:07:52)
```

Round 3, shard 4 (job 159263603173, interpreter lock released):

```text
07:16:52.97 hang-guard: gw0 (pid 2315) is still running tests/session/test_ci3_planted_hang_releases_the_gil.py::test_a_planted_native_hang_that_releases_the_interpreter_lock 30 s after its 240 s limit; its Python stacks, its native stacks, then its end follow
07:16:52.97   File ".../tests/session/test_ci3_planted_hang_releases_the_gil.py", line 8 in test_a_planted_native_hang_that_releases_the_interpreter_lock
07:16:56.02 hang-guard: /tmp/wheeltest/bin/py-spy dump --native --pid 2315
07:16:56.02     pthread_mutex_lock (libc.so.6)
07:16:56.02 hang-guard: killed gw0 (pid 2315) in tests/session/test_ci3_planted_hang_releases_the_gil.py::test_a_planted_native_hang_that_releases_the_interpreter_lock
07:16:58.83 hang-guard: this test hung on gw0, the guard ended it and it is not run again
07:16:59.02 1 failed, 6332 passed, 27 skipped, 8 xfailed, 15 warnings, 1 error in 438.55s (0:07:18)
```

| Planted hang | Hang began (banner less 270 s) | Named | Killed | Job ended | Hang to job end | Job length |
|---|---|---|---|---|---|---|
| shard 3, lock held | about 07:12:20 | 07:16:49.76 | 07:16:52.13 | 07:16:59 | 4 min 39 s | 8 min 15 s |
| shard 4, lock released | about 07:12:23 | 07:16:52.97 | 07:16:56.02 | 07:17:01 | 4 min 38 s | 7 min 41 s |

The gate job `build + import smoke (debug, host)` failed in each round (jobs 159238344328,
159255144644 and 159267930293), and the report step `facade test times` ran in every
planted shard: it printed the durations in round 3 and `Shard N left no readable JUnit
report` in rounds 1 and 2.

### Green rounds before and after

Before: scratch pull request #1702, staging `a6ecdb6f5` with one inert line, smoke runs B1
51529781523, B2 51535287610, B3 51540124705, B4 51545144135, B5 51550223687. After: scratch
pull request #1700 with the final guard and the spill setting, smoke runs A3 51547686321, A4
51552787222, A5 51555456265, A6 51558074027, A7 51560646364. Two earlier after rounds, X1
51537737253 and X2 51542606345, ran a guard that rewrote its state file with `write_text`
and are not counted. Every shard of every round was green. The times are of the pytest step
and of the job, the median of five rounds.

| Shard | Step before | Step after | Change | Job before | Job after | Change | Step before, min to max | Step after, min to max |
|---|---|---|---|---|---|---|---|---|
| 0 | 213 s | 189 s | -24 s | 236 s | 211 s | -25 s | 162 to 246 s | 160 to 255 s |
| 1 | 175 s | 147 s | -28 s | 193 s | 185 s | -8 s | 154 to 213 s | 135 to 182 s |
| 2 | 137 s | 162 s | +25 s | 170 s | 187 s | +17 s | 134 to 207 s | 138 to 204 s |
| 3 | 143 s | 191 s | +48 s | 179 s | 216 s | +37 s | 137 to 186 s | 144 to 212 s |
| 4 | 153 s | 153 s | +0 s | 185 s | 177 s | -8 s | 119 to 209 s | 126 to 214 s |
| 5 | 213 s | 197 s | -16 s | 237 s | 225 s | -12 s | 171 to 214 s | 179 to 227 s |
| 6 | 167 s | 171 s | +4 s | 189 s | 187 s | -2 s | 156 to 250 s | 140 to 201 s |
| 7 | 172 s | 169 s | -3 s | 191 s | 200 s | +9 s | 132 to 174 s | 148 to 212 s |
| 8 | 171 s | 156 s | -15 s | 196 s | 177 s | -19 s | 160 to 172 s | 139 to 185 s |
| 9 | 175 s | 175 s | +0 s | 201 s | 199 s | -2 s | 167 to 196 s | 138 to 202 s |

Summed over the ten shards, a round's pytest steps took 1636, 1719, 1752, 1809, 1817 s
before (median 1752 s) and 1660, 1670, 1695, 1743, 1911 s after (median 1695 s). The mean of
the ten per-shard median changes is -0.9 s; 2 shards (2, 3) show more than +5 s.

The rounds of shards 2 and 3 land in two speed groups, and so do their files. Shard 3's
summed file times were 488, 510, 611, 668 and 494 s before and 683, 539, 517, 693 and
763 s after. `test_zone_horizon_render_1.py` took 71, 68, 96, 93 and 71 s before and 122,
96, 71, 122 and 122 s after: the same three speeds on both sides, a property of the
runner. The after rounds of shards 2 and 3 drew more slow runners, which accounts for their
+25 s and +48 s. Five rounds a side cannot settle a 5 s limit at this noise, since the same
code on the same shard spans up to 95 s. The controlled measurement above puts the guard
at about a second a shard. The spill setting changes nothing in a green round unless a hash
repartition spills; `test_t2_spill_reach.py` took 2.9 s in round X1 against 3.5 s and
3.1 s in B1 and B2.

### Test lists

The test lists are the same before and after. Collected with the hosted wheel of the
second sighting, staging `a6ecdb6f5` and the measured branch both have 720 files and
54,016 test ids. Staging `91c9a0f39` and the final branch both have 721 files and 54,019
ids. The lists are identical shard by shard, no file is in two shards, and
`python3 scripts/facade_shards.py check` passes. No test was skipped, quarantined,
retried or moved.

## Remaining risks

- The setting costs time only when a hash repartition spills: the join loop took about
  0.9 s an attempt instead of 0.23 s, and the 4 MiB test 6.65 s on disk against 1.81 s on
  tmpfs. A DataFusion release with pull request 24891, 55.4 or 56, removes the cause and
  lets the setting go.
- A user who sets `datafusion.execution.max_spill_file_size_bytes` brings the hang back.
- A planted worker in round 1 held 389 idle `http.server` request threads, a thread leak in
  an earlier test of shard 3 that this change does not chase.
- The guard needs `pytest-timeout` to arm its timer. A test with `timeout(0)` has no
  deadline and is covered only by the stall rule and the step limit.
