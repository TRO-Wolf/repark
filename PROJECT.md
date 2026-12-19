# RePark product charter

## What RePark is

RePark aims to replace Spark in production ETL for the operator’s Airflow and dbt
pipelines. Success means a scheduled job can move to RePark, write the same Iceberg
data, survive a retry and meet its operating budget. Count jobs that do this end to
end. A function count, a parser match or a successful install proves less.

Start with one embedded Rust process, Arrow data and a Python wheel. Users can bring
existing PySpark jobs through the Spark facade, use native Trino-style SQL or build
lazy DataFrames. Keep Iceberg commits, evolution and recovery common across interfaces.
Glue is the primary AWS catalog and S3 Tables the second. The [architecture](ARCHITECTURE.md)
distinguishes what serves requests from what is under construction.

## Goals

| Priority | Outcome | Evidence |
|---|---|---|
| P0 | Data remains trustworthy through normal operation and failure. | Independent reads of committed rows and metadata, safe refusals, recovery tests and catalog-specific results. |
| P0 | An operator can rely on a precisely scoped Iceberg capability. | A candidate-specific assessment against the [production rubric](docs/production-grade.md) and an explicit scope decision. |
| P1 | Existing workloads can migrate with minimal changes. | Replay the same inputs against Spark, then compare full scheduled runs, retries and rollback. |
| P1 | RePark owns the semantics and eventually execution of its queries. | Qualify each statement family independently. Track how much traffic actually takes the new route. |
| P2 | Make useful jobs faster and support more workloads. | Reproducible latency, memory and cost measurements. Each expansion names a workload and a test. |

Performance ceilings apply at every priority. A connector required by an approved
migration belongs with that migration. [ROADMAP.md](ROADMAP.md) defines milestone exits
and maps them to the [release commitments](task/roadmap/epic-term/release-roadmap-2026-08-29.md#release-lines-one-outcome-each).
[STATUS.md](STATUS.md) names the active objective and measured results.

## Priority order when goals collide

Resolve a conflict in this order and record any accepted limitation with its evidence.

1. **Data safety.** Persisted-data semantics change only with compatibility tests against data
   the shipped engine wrote, an explicit assessment of existing rows, and a documented, tested
   repair, migration or recovery procedure, including its limits.
2. **Correctness against the oracle.** The Spark door answers as live Spark does; the native door
   as its own contract says. Measured, never inferred from reviewer consensus.
3. **The performance ceiling.** A unit that moves a reference workload past the ceiling its card
   sets does not merge (see "Performance posture").
4. **Parity completeness.** A divergence that cannot close inside 1–3 becomes a dated registry
   row; that is the honest outcome, not a failure.
5. **Surface breadth.** New names and features come last.

## What production-grade means

A capability claims production-grade only with evidence scoped to what it touches:

- measured on the AWS tier (Glue, S3 Tables) wherever it touches a catalog or object store;
- its failure modes named — what a failed commit leaves behind, which errors raise, which paths
  refuse cleanly;
- no silent degradation — a path the engine cannot handle refuses by name; a skipped, quarantined
  or degraded path is a user-visible contract, never only a log line;
- every known divergence a dated row in the registry,
  [docs/spark-sql-iceberg-parity.md](docs/spark-sql-iceberg-parity.md);
- a committed baseline for its reference workload (next section);
- for CDC, the guarantees the CDC north-star card defines: crash recovery, durability of
  acknowledged data, replay, bounded resources, observable progress.

The term's definition and review rubric: [docs/production-grade.md](docs/production-grade.md).

## Performance posture

Performance is advanced, not only defended. Each load-bearing surface has a reference workload;
its baseline is committed under the index [docs/perf/map.md](docs/perf/map.md) and its acceptance
target lives in the approved performance card, never here. Regression ceilings are set per card
by the owner, measured by the protocol recorded with that card's evidence, and a measured
trade-off is accepted only by a dated owner carve-out. Ceilings are floors of discipline, not the
goal.

| Surface | Reference workload |
|---|---|
| Iceberg scan | a full scan measured against the equivalent Parquet scan; statistics folds only where the spec makes them exact, the scan path kept |
| Iceberg DML on Glue | INSERT, MERGE, UPDATE on a Glue table, metadata round trips per statement counted |
| Analytics | grouped aggregation and windows at 1e6–1e7 rows against DuckDB on the same data |
| TA serving | many-symbol windows, wide multi-indicator SELECT, last-row serving against `polars_talib` |
| dbt-repark | the reference dbt project end to end |
| ETL job vs Spark | the reference ETL shapes (read Iceberg, join, aggregate, write Iceberg; read Postgres, transform, write Iceberg) measured against Spark 4.1.2 local mode on the same box and data; the gate and the published targets are on the [PERF-BASELINE-2 card](task/roadmap/mid-term/perf-baseline-2-card-2026-11-08.md) |
| Connector read | partitioned parallel read of one table straight into Arrow against ConnectorX; the gate is on the [C-3 work order](task/wo/c-3-partitioned-reads.md) (the 1.6 and 1.10 read bar, moved into the intent table) |

## Non-negotiable invariants (do not undo)

- **iceberg-rust is forked & owned; DataFusion is built ON (not forked).** The
  `TRO-Wolf/iceberg-rust` fork is a **sibling sub-project we own** (1:1 Java `iceberg-core`
  parity), a **separate repo, never vendored**; the engine-agnostic table-format work lives in the
  fork. `[patch.crates-io]` + rev-pin is the wiring (from phase 1). See
  [docs/adr/0001-own-iceberg-fork.md](docs/adr/0001-own-iceberg-fork.md). Ownership carries
  the sync obligations in [docs/fork-sync.md](docs/fork-sync.md): pin bumps only by their own PR,
  upstream drift tracked against its thresholds.
- **Two honest SQL doors, no blended parser** —
  [docs/adr/0002-two-sql-doors.md](docs/adr/0002-two-sql-doors.md).
- **Server-prep disciplines from day one** (everything-through-Session, bindings-as-thin-adapter) —
  [docs/adr/0004-server-prep-disciplines.md](docs/adr/0004-server-prep-disciplines.md).
- **No PyIceberg in any form.** **No Sail / PySail dependency, in code or build, ever**; own-the-stack.
  **Reading Sail's design and source as a reference is allowed and encouraged** for the Spark Connect
  server, the plan and execution split, and the compatibility-surface crate shape, each borrowed idea
  cited in the unit's `map.md`.
  From 2026-12-05 that reading is a required first step of any Spark-semantics unit, lakeserve (a
  Sail-derived project) falls under the same rule, both may be run as outside comparison engines in
  scratch, and porting code needs the owner's word per piece and a NOTICE entry.
- **`unsafe_code = "forbid"`** workspace-wide EXCEPT `crates/repark-python` (landed phase-3 PR-3;
  the crate sets a local `unsafe_code = "allow"` because PyO3 macros expand to `unsafe`).
- **Tests land with the code** (same commit); `cargo test --workspace` is the test command.
- **`map.md` where the architecture needs one**, kept honest by the sync and size gates; lockstep with code is a warning, not a gate.
- **Pin one DataFusion family** across all DF-touching crates; `Cargo.toml` is the SSOT;
  `Cargo.lock` checked in.
- **Distribution is a planned shape, reached behind the `ExecutionBackend` seam**, after the server
  core. The seam is the commitment; the substrate is chosen by a sketch unit, not by default. Until
  then no unit introduces process-global state, places semantics in Python or pre-parse text rewrites
  where a plan rule can carry them, or adds a physical operator without a stated serialization story.

## Semantic precedence

When a behavior is undecided, measure the actual input and settings against the
reference for that interface. Implement the decision in Rust. Refuse unsupported
cases by name when there is no measured answer. Record differences in the registry.

| Interface | Reference in order |
|---|---|
| Spark SQL, facade and future Spark Connect | Spark 4.1.2, with each relevant ANSI mode |
| Native SQL | ANSI as Trino implements it, then DuckDB |
| Native DataFrame | Polars, then DuckDB for SQL equivalents |
| Connectors | The source system for results, ConnectorX and ADBC for read design |
| CDC | Flink guarantees and the [CDC acceptance criteria](task/roadmap/epic-term/cdc-microbatch-north-star-2026-10-05.md) |

## Target architecture

The long-term target is an owned Rust engine. Apache DataFusion serves queries
during migration. The [engine design](docs/engine/architecture.md) defines the plan
boundaries. Each session has one dialect. The Spark interface speaks Spark SQL,
and native SQL defaults to Trino. The server must preserve those boundaries.

## Not now, and why

Single-writer-per-table is the migration boundary. Concurrent writers need separate
evidence. Fleet-parallel jobs can run independently. Server access precedes distributed
single-query execution, which needs a coordinator that can commit Iceberg writes.
The private v1 predecessor is bugfix-only. This repository is the sole forward target.

## Explicitly out of scope (do not reintroduce without a decision)

Keep PyIceberg out of the stack, including `pyiceberg_core`. Ballista cannot
serialize the Iceberg write and commit nodes. Do not use it for writes.
See [CONTRIBUTING.md](CONTRIBUTING.md) for external contributions.

## Upstream contribution policy

RePark owns the Iceberg fork. Upstream changes can be cherry-picked, and
contributing primitives upstream is optional.

## Year one

Priorities serve **the operator's production data-engineering workloads (Airflow + Iceberg +
dbt)**. Load-bearing surfaces, in order: (1) the SQL engine with Iceberg DML, (2) **dbt-repark**
(engine embedded in the dbt process — dbt-duckdb precedent), (3) the lazy DataFrame API for Airflow
tasks. The PySpark facade's year-one job: migrate existing pipelines without rewrites.

**The second-user review.** Year one optimises for one known workload, which is why its
requirements are true and its baselines are real. The first external workload running in
production against the engine triggers a review — of opening external patches, of the
additive-only freeze on native-door names, of ML 2.x funding — each a separate decision, none
automatic. Until then the native door is not widened for hypothetical users.

## Supporting decisions

The [original charter](https://github.com/TRO-Wolf/repark/blob/5342d268cb1aed68f40e85a7e1b3063577495998/PROJECT.md)
preserves the detailed feature inventory and validation commitments. The
[release policy](docs/release.md) governs API compatibility. Build, repository
checks and the delivery process live in [DEVELOPMENT.md](DEVELOPMENT.md).
