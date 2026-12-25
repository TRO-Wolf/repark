# The long-horizon programs, as decided on 22 December 2026

This slate records seven programs that run beside the [milestones](../ROADMAP.md),
the project owner's decisions about them, and what is still open.
[STATUS.md](../STATUS.md) names the current objective and takes precedence.
A program earns nothing by being listed here: each package still needs its own
evidence, review and merge word under [AGENTS.md](../AGENTS.md).

Every decision below is the owner's, given on 22 December 2026 (UTC). Times are
approximate. A decision that carries a condition says so.

## Order

Fill free seats in this order: catalogs and Iceberg, build and CI, the engine's
`SELECT` route, Spark compatibility, indicators. Decided about 18:09. About 18:28
the owner added that a fast CI/CD is a priority for this repository.

The owner's stated priority, about 17:35: AWS Glue and S3 Tables are the two
primary catalogs and must be right before anything else on the Iceberg side.

## The programs

### A · Iceberg in the workspace

Aim: Iceberg code that the project owns, in layered crates, with one storage
layer and no DataFusion inside it, and the production label earned on that code.

| Package | Scope |
|---|---|
| Vendoring and crate split | Done on `staging`: the fork is vendored under `vendor/iceberg-rust/` and split into layered crates. |
| Parallel row-level writes | DELETE, UPDATE and MERGE rewrite on every processor. A failed statement deletes its files only after a commit that was provably refused. |
| Session beside a namespace that cannot be listed | Done on `staging`. A session starts under least privilege. |
| Fewer catalog requests | One table load for a statement and one at commit. No table listing at session start. A session starts with a visible warning when the list of namespaces is refused for lack of permission. An error names the reason when storage refuses a table's files. |
| Catalog checks on every pull request | The parity matrix runs through the real Glue and S3 Tables clients against a local stand-in. A cell that differs is a finding, not a fix inside that package. |
| Spark differences | The matrix cells where RePark differs from Spark, including `DROP TABLE` on a local warehouse, which removes the table's files as Spark does. This applies to a local file system only, never to Glue, S3 Tables or an object store. |
| Own manifest decoder | Read and write manifests without the general Avro reader. |
| Scan planning on every processor | Plan large scans in parallel. |
| One storage layer | Iceberg file access moves from OpenDAL to `object_store`, with one credential lookup and one retry rule, for S3, local files and memory. See the conditions below. |
| Upstream watch | A monthly job lists upstream iceberg-rust's correctness and security commits. A builder ports the ones that apply, each as a reviewed change recorded in `vendor/iceberg-rust/PROVENANCE.md`. |

Decisions:

- **Earn the production label back on this code.** Yes, about 18:09. It needs
  three things from the owner. Two are given: the release candidate is the
  `staging` revision that holds the parallel row-level writes, the decimal
  literal fix and the Spark differences, and the AWS round on it is
  authorized (see "Promotion and AWS"). The third is open: the deployed plans
  and run history of the scheduled silver dimensions job for the
  [exposure check](../docs/cutover/silver-exposure.md).
- **One storage layer.** Yes, about 18:09, on two conditions: performance stays
  solid, and the same Spark SQL statements and API calls keep working. Both are
  proofs that package must carry.
- **ORC and Avro data files stay.** RePark writes and reads both and equals Spark
  on the 13 matrix cells that cover them.
- **Azure, Google Cloud and HDFS do not matter for now.** A REST catalog can
  come back later as a plugin.
- **Out of scope until the label is back:** multi-writer commits, format
  version 4 and table encryption. One writer per table stays the policy.
- **Upstream watch.** Yes.
- **Promotion and AWS.** One round, on the release candidate: the parallel
  row-level writes, the decimal literal fix and the Spark differences merged,
  one full pass of every instrument on that `staging` revision, promotion to
  `main`, then the AWS acceptance runs. About 19:13 the owner gave both words
  in advance for that revision once the full pass is green. A release, a
  change to IAM and any other revision still need their own word. (Since
  24 December a later promotion and its AWS runs follow the standing rules
  below.)

### B · Spark compatibility

Aim: close the gap to PySpark in campaigns, each measured on the
[Spark-door scoreboard](../python/repark-parity/src/repark_parity/scoreboard/map.md).

Decisions:

- **Three numbers from each run.** Yes: equal of all cells, equal of the cells
  Spark answers, and agreement, which also counts both engines refusing alike.
- **Refused by design.** Sketch functions, JVM reflection, and seeded random
  numbers that depend on Spark's partitions. XML and xpath, geospatial and
  VARIANT are not refused: the owner asked for them about 18:09 and confirmed
  about 18:28. They become campaigns; each starts by measuring Spark 4.1.2's
  full surface, because the corpus holds only about 24, 20 and 14 cells for
  them. Collations come later.
- **The old Spark door.** The rule of 6 December stays: the route that runs on
  DataFusion takes only fixes for wrong writes and lost data. A silent wrong
  value counts as such a fix. The goal stays to remove DataFusion completely,
  so compatibility work goes into the own analyzer.
- **Decimal literals in `F.expr`.** Fix approved about 17:35. A filter built
  from such text lost a row on an Iceberg write.

### C · The own engine

Aim: every route served by RePark's parser and analyzer, then its own
execution, then DataFusion deleted. This is milestones M3 and M4.

First steps: serve `SELECT` through the own analyzer, and start a DataFrame
front end in Rust so that DataFrame methods reach the own analyzer too.

Decision, about 18:09 and made precise about 18:28: a DataFrame shown in a
Jupyter notebook looks exactly like the one in the .NET sibling,
[repark-dotnet](https://github.com/TRO-Wolf/repark-dotnet). That view is a table
with the data type under each column name, `NULL` in italics, values cut at
20 characters, 20 rows, and a footer with the row count or "only showing top
N rows". The decision is about the display. It does not change the names of
the DataFrame API.

Decisions about distributed execution, about 19:10. The design is the one in the
[engine layout](../docs/engine/architecture.md#single-process-and-distributed-are-one-design):
one coordinator that plans and commits, workers that run plan fragments, files
between stages first.

- **The Ballista executor is frozen.** `repark-distributed` takes no new work,
  its CI job moves to a nightly run, and the crate is deleted with DataFusion.
- **`PROJECT.md` and ADR-0004 follow the engine layout.** The substrate is
  RePark's own engine. The order of cluster and server is open until writes
  run on the own engine.
- **The first target for a cluster is Kubernetes on AWS (EKS).**

What the design asks of present packages: the statement's table handle in the
catalog-requests package is plain data; scan tasks stay sendable; the storage
layer takes credentials from the session; the plugin contract carries function
ids and aggregate state that can be saved and merged before it freezes.

### D · Performance lab

Aim: a nightly performance record and a gate, with DuckDB as the reference and
Spark as the floor.

Decision, about 19:13: on TPC-H at scale 10, RePark takes at most 2.5 times
DuckDB's time by the end of February 2027 and 1.5 times at the end of the
program. Measured on 22 December on one machine: RePark 30.3 s, DuckDB 6.9 s,
Spark 73.4 s. No paid CI runners until the free CI changes are in and measured.

### E · Indicators

Aim: all 158 TA-Lib functions, bit-exact, at C speed through the engine.
First step: kernels that write in place, and the 90 missing functions.

### F · Extensibility

Aim: a frozen plugin boundary over the Arrow C interface, so that indicators,
ML and catalogs ship as extensions on the contract outside authors use.

Decisions:

- **Documentation comments** are allowed on the two plugin SDK crates,
  `repark-plugin-abi` and `repark-plugin`, and nowhere else. Decided about
  18:13. The package that creates those crates amends the comment rule in
  [AGENTS.md](../AGENTS.md).
- **`unsafe` Rust.** Decided about 18:28. It stays forbidden by the workspace
  lint. It is allowed in the Python binding, the two plugin boundary crates,
  and kernel crates on a named list. A crate joins the list only with a
  measurement of what the unsafe code buys. Every unsafe function is
  registered in that crate's `UNSAFE.md` with the condition it relies on, a
  script checks the register, and the crate runs under Miri nightly with the
  aliasing checks on. For comparison, measured on a Polars checkout of 27
  August 2026: no crate forbids `unsafe`, and 81% of its 4,002 uses sit in
  the compute and storage crates.
- **The list and its entry bar.** Decided about 19:10. Nothing joins the list
  now. The vendored Iceberg crates go under the workspace lint, and their two
  uses are kept or replaced by measurement. The first entries come when reads
  move to the own engine: construction of arrays the kernel just produced,
  compaction writes for filter and take, row encoding for sort, group-by and
  exchange keys, the dispatch points for vector instructions, and
  memory-mapped spill files. Never: parser, analyzer, planners, catalogs,
  Iceberg metadata and commit, storage, coordinator, indicators. The entry
  bar: a safe and an unsafe version of the kernel both exist; the gain shows
  in three builds with different code layout; it is at least 15% on the
  kernel benchmark and visible on a workload query; the safe version stays as
  the reference for tests. Measured on 22 December on isolated loops: only a
  write at a data-dependent position (24% to 31%) and construction without a
  second check (39% on a cheap function) gained, and the same code moved by
  up to 30% between two builds from layout alone.

### G · Build and CI

Aim: a shorter round from push to green, and a protocol that makes a large
pull request safe to merge.

Measured on 22 December from the 44 pushes to pull requests since 20 December:
push to green takes a median of 14.5 minutes, and one round in ten takes over
36 minutes when the cache misses. The Rust test run is the longest job at a
median of 15.7 minutes. Seven of 33 green rounds were caused only by merging
`staging` into a branch.

A merge queue is not available: GitHub offers it only to repositories owned by
an organization.

Decisions, about 18:28:

- **Caches and partitions first.** Cache the workspace crates and run the Rust
  tests in partitions. The split of `repark-spark` comes later, when few
  lanes are open.
- **Spark's own test files** run in CI as a separate job after the wheel
  build, fetched at a pinned tag. The job is not a required check at first.
- **The Ballista job moves to a nightly run** (about 19:10). In the sample it
  used 469 of 3,861 runner-minutes.

## Standing rules written down on 24 December 2026

The owner approved writing them down that day. Each binds every lane and every brief.

- **Who decides.** [AGENTS.md](../AGENTS.md#who-decides) now says what an agent decides,
  what is allowed when its conditions hold, and what stays the owner's. For a promotion
  and for the AWS runs it replaces the sentence above that every other revision needs its
  own word. A release and a change to IAM still need the owner's word.
- **Titles** (the owner). A pull request's title and its squash subject start with
  `type(scope): `, as the history before 20 December does. The rule is in
  [AGENTS.md](../AGENTS.md#deliver-a-change).
- **No links to other projects.** On 24 December a commit message named another
  project's issue in GitHub's short form, and GitHub posted a public link to this
  repository on that issue. It cannot be removed. The rule is in
  [AGENTS.md](../AGENTS.md#safety).
- **One seat on Spark** (the owner). One seat stays on Spark compatibility. It takes wrong
  values, lost data and wrong writes only, as the rule of 6 December says.
- **No report to DataFusion** (the owner). No report, issue or pull request goes upstream
  to DataFusion, because the project is moving off it. The rule of 6 December decides
  what the route itself still takes.

## Still open

| Question | State |
|---|---|
| Who runs the exposure check on the silver job | Pending. |
| Whether `repark.write.max-concurrent-files` becomes a true cap for rewrites | The owner asked for a measurement on large files first. A rewrite of 64 small files used the same memory with one writer as with 26. |
| Which job outgrows one machine | Pending. |
| Whether the cluster or the server is built first | Open until writes run on the own engine. |
