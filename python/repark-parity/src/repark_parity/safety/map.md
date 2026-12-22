# M0 safety replay

Test one Linux x86-64 RePark wheel on the [original 445 cases](../../../../../docs/cutover/m0-qualification-2026-12-20.md),
[48 grouping alias cases](../../../../../docs/cutover/alias-chain-2026-12-20.md),
[72 grouping and XOR cases](../../../../../docs/cutover/staging-review-2026-12-21.md) and
[358 branch, tag, write-audit-publish and empty-write scripts](../../../../../docs/cutover/branch-refs-2026-12-22.md).
All warehouses are local and disposable. The reference uses Spark 4.1.2,
Iceberg 1.11.0 and UTC. No AWS access is needed.

## Run from a checkout

Use Python 3.12, Java 21, Make and uv. Run the setup once with network access.
It creates a dedicated environment under `scratch/safety`,
installs dependencies from `uv.lock` and verifies the Iceberg runtime digest.
Setup tries Maven Central and its Google mirror on transport failure or
rate limiting. A digest mismatch stops setup immediately. On an offline
host, provision those files first. An existing pinned jar may
be supplied through `SPARK_ICEBERG_JAR`.

```sh
make safety-setup
export WHEEL=/absolute/path/to/repark-version-platform.whl
make qualify-safety
```

Use a trusted wheel. Each run installs only that artifact in a private temporary
directory with networking disabled for uv. The worker checks the loaded Python
package and native extension paths. The report identifies the wheel by SHA-256.
No candidate result is reused.

| Command after exporting `WHEEL` | Coverage |
|---|---|
| `make qualify-safety CASE=f2-shadow` | One grouping query, no JVM |
| `make qualify-safety CASE=integer-negation/minus_n/true/insert` | One overflow and Spark readback |
| `make qualify-safety FAMILY=integer-negation` | 104 integer cases. Other families are `f1` through `f6`, `chain`, `grouping`, `xor`, `refs` and `x`. |
| `make qualify-safety MODE=affected BASE=origin/staging` | Narrow only explicitly mapped tests and probes. Unknown, empty or unavailable diffs run everything. |
| `make qualify-safety` | All 923 cases against recorded answers, including 623 independent Spark write checks |
| `make qualify-safety MODE=live` | Also recompute all Spark answers and compare them with the pinned reference |
| `make qualify-safety WORKERS=1 REUSE=0` | Isolate every case, including read-only queries, as a timing and interference control |

Inspect `scratch/safety/report.json` or set `REPORT`
to a unique file for each run. Exit zero requires every selected case to
satisfy policy. Always check `complete_suite` before treating a result as
full coverage. An infrastructure failure exits nonzero. Reports include
per-case setup, action and readback milliseconds. Setup time is charged to
the first member of a group. The elapsed time includes startup and cleanup.

## Policy

The digest covers the original, alias-chain, staging-review and branch-refs JSONL files in order.
The two grouping regressions can refuse before execution or return the Spark answer.
All 48 XOR cases must match Spark. Historical wrong results remain available for tests.

- A successful read compares field names and simple types for CONT2, result
  types for integer probes, and unordered rows with duplicates and nulls.
  CONT2 preserves the original string encoding for non-null cells.
- Every attempted write gets an independent Spark read, including table
  absence. Compare stored rows, field names and simple types, and the snapshot
  ID sequence before and after. Hash local files to detect mutations on refusal.
  A wrong value fails even if the row count and snapshot count agree.
- A new refusal or changed recorded error category fails. Both-refused cases
  track compatibility separately. They do not establish identical diagnostics.
  Integer overflow must match Spark and preserve the seed and snapshot IDs.
- Empty writes must match Spark's snapshot count. Failed creates must leave
  the target absent, including its directory. Repeat both recorded failures
  and verify corrected same-name retries on disposable fixtures. Spark checks
  that the original targets are absent and each retry has the two expected rows.
- A `refs` script compares every statement's acceptance, the rows and fields on each
  branch and tag, and each ref's snapshot operations from the root. RePark's own
  read must equal the Spark readback. A refused statement may leave only what Spark leaves.
- `DIFFERS_FROM_SPARK` marks 13 named `refs` cases whose history lacks or relabels
  a snapshot with identical rows. It is neither a match nor a failure. The report
  repeats them under `differences_from_spark` with both histories, and every run
  prints them. Any other change in those cases fails.
- Live runs never replace expected results. Investigate drift against the
  raw `live` observations. Review input changes, regenerate the reference
  with the pinned runtime and review each changed outcome before updating
  the recorded data and digests together. A passing replay does not establish
  production readiness or qualify other platforms.

## Implementation

| File | Responsibility |
|---|---|
| `__init__.py`, `__main__.py`, `cli.py` | Selection, bounded concurrency settings, exit code and atomic JSON report |
| `prepare.py` | Download and verify the pinned Iceberg runtime |
| `corpus.py` | Validate immutable evidence, apply the two isolated setup results and group compatible fixtures |
| `dataframes.py` | Translate recorded DataFrame actions to explicit calls without executing Python text |
| `run.py` | Isolated wheel installation, process batches with scoreboard thread limits, one Iceberg matrix Spark driver |
| `engine.py` | SQL and DataFrame execution, retries, file checks, snapshot inspection and cross-engine readback |
| `refs.py` | Script steps, reads of every ref, and the named differences from Spark |
| `write_reference.json` | Live Spark field signatures and before/after snapshot counts by write ID, in that order |
| `verdict.py` | Match results, reject missing IDs and drift, and report compatibility gaps |

## CI

The required smoke job consumes the safety result on wheel-relevant changes.
PRs use affected selection. Integration pushes run the complete recorded suite.
The existing nightly workflow also runs live comparisons on its built wheel.
Tag builds run live against the release Linux x86-64 wheel before publication.
The reusable workflow uploads `safety-report` even when comparisons fail.
Schedules run from the default branch once that branch contains the workflow.

## Initial timings and controls

On December 20, 2026 the Linux CI wheel from `46cd85ed1` completed all 445
cases with the same verdicts under 1, 2, 4 and 8 RePark workers. One fresh
command per setting used a 28-CPU affinity mask on the development host.
The workspace was also building Rust code. These are local observations.
They exclude setup and wheel compilation, and include starting Spark.

| Workers | Wall seconds |
|---:|---:|
| 1 | 39.39 |
| 2 | 31.01 |
| 4 | 21.19 |
| 8 | 19.39 |

Four workers used 166 fixture groups. Forcing 445 separate setups took 28.21s.
The full live comparison took 152.45s. The default scales with available CPUs
and caps at four. Using eight workers saved 1.8s here and doubled the worker
count. The wheel cache added after this comparison keys uv's unpacked files by
artifact digest. Each run copies the files into a new installation. A repeated
`f2-shadow` read took 1.83s with a warm cache. The integer family took 12.23s,
above the 10s goal. Cold starts and storage contention can take longer.

With the `refs` family a recorded run took 105s and a live run 592s on a busy shared
host on December 22, 2026. The hosted job has a limit of 30 minutes.

The [published wheel](../../../../../docs/cutover/m0-qualification-2026-12-20.md#what-ran)
failed 259 checks, including 55 wrong stored results and 37 unexpected commits.
Use it as a negative control. In addition, the [unit tests](../../../tests/test_safety_replay.py)
change a single stored value while preserving the row count and require failure.
