# RePark's own query engine: the layout of record

**Status.** The owner adopted this structure as the layout of record on 2026-12-06. Nothing is built yet
beyond the skeleton of engine unit F0: twelve empty crates, each holding only its contract in its `map.md`,
and the gates marked as existing in [the rules table](#twelve-rules-each-with-a-gate). The product still runs
on DataFusion. The units that build it are in [build-plan.md](build-plan.md).

This is the crate structure for RePark's own query engine, with no DataFusion at the end. It covers the
single-process engine and the distributed one in the same design, and the order to build it side by side with
what ships today.

## The design on one screen

- **Five plans, one direction.** A query passes through an unresolved plan, a bound logical plan, a physical
  plan and batches. Only the unresolved plan holds column names. After the analyzer, a column is an id and no
  later stage can look a name up.
- **About 40 small crates in ten rings.** Each crate has one job that fits in a sentence. A crate may depend
  only on rings below it, and the crate-graph gate RePark already runs enforces every edge.
- **Meaning is separate from speed.** Rewrites that give SQL its meaning sit in their own stage and cannot be
  switched off. The optimizer is optional: with it turned off, every answer and every error must stay the same.
- **The first visible result needs 12 crates.** Our parser and analyzer go in front of DataFusion, which then
  receives columns named by id. That ends the name-capture family measured on 2026-12-06 before any execution
  code is written.
- **Distributed is the same engine.** Partitioning is a property of every physical operator, the physical plan
  is data that can be sent to another machine, and an exchange is memory in one process and files or a network
  between machines.
- **DataFusion lives in one temporary crate** during the migration and is deleted with it.

## The life of a query

Plans are data that crosses a crate boundary; stages are code that turns one plan into the next.

| Step | Kind | What it is |
|---|---|---|
| Front end | stage | Parser or DataFrame call: Spark SQL text, PySpark calls, later Spark Connect, Polars calls, ANSI SQL. |
| Plan spec | plan | Names as written, with source positions. The only plan with column names. |
| Analyzer | stage | Binds each name once by Spark's rules, types everything, picks the error. |
| Logical plan | plan | Columns are ids. Types and nullability on every expression. Functions resolved. |
| Lowering | stage | Meaning: subqueries to joins, set operations, row changes. Always on. |
| Optimizer | stage | Speed only. Can be switched off without changing an answer. |
| Physical planner | stage | Algorithms, partial and final steps, exchanges, fragments. |
| Physical plan | plan | Serializable. Columns are positions. Each operator states its partitioning. |
| Runtime | stage | Pipelines over morsels, on one machine or many. |
| Batches | data | Arrow columns with a selection and a sequence number. |

How a column is named in each plan:

| Plan | How a column is named | Who may create it | What it guarantees |
|---|---|---|---|
| plan spec | Name parts as the user wrote them, plus a source position | Front ends | Nothing is resolved; any front end can produce it |
| logical plan | A column id minted by the analyzer; outer references carry their depth | Analyzer, then lowering and optimizer | Every id has one producer; types agree; no name lookups are possible |
| physical plan | A position in the input batch | Physical planner | Required properties of each operator are satisfied; the plan survives a round trip through serialization |

## The crates

A crate depends only on rings below its own. Crates in one ring do not depend on each other unless the edge is
declared in the crate-graph gate. **F0** marks the twelve crates of stages S0 to S2, which exist as skeletons
with their contracts; every other crate is **planned** and has no directory until its first unit. The ring of
each existing engine crate and every declared edge are in `scripts/check_crate_dag.py` (`ENGINE_RINGS`,
`ALLOWED_EDGES`); this table does not replace it.

| Ring | Crate | Its one job | State |
|---|---|---|---|
| 0 foundation | [repark-error](../../crates/repark-error/map.md) | Every error RePark can raise, as data: Spark's error class, SQLSTATE, message template, and the position in the query it points at. | F0 |
| 0 foundation | [repark-types](../../crates/repark-types/map.md) | Logical types, schemas with nullability and Iceberg field ids, scalar values, and the mapping to Arrow. | F0 |
| 0 foundation | repark-batch | The unit of data that flows: Arrow columns, a selection, a sequence number that keeps row order without sorting, and room for a change-operation column. | planned (S4) |
| 0 foundation | [repark-conf](../../crates/repark-conf/map.md) | Settings declared once with type, default and the version that changed them; a query takes an immutable snapshot. | F0 |
| 1 contracts | [repark-plan-spec](../../crates/repark-plan-spec/map.md) | The unresolved plan every front end produces. | F0 |
| 1 contracts | [repark-plan-logical](../../crates/repark-plan-logical/map.md) | The bound plan: column ids, typed expressions with nullability, resolved functions, a dependent join for correlated subqueries, the row-change operators, a validator and EXPLAIN. | F0 |
| 1 contracts | repark-plan-physical | Operators with required and provided distribution, partitioning and ordering; exchanges; fragments; a versioned serialized form. | planned |
| 1 contracts | [repark-function-api](../../crates/repark-function-api/map.md) | What a function declares (type rule, null handling, determinism, whether it can fail, whether it folds) and how it is called on vectors. Aggregates are create, add, merge, serialize, finish. | F0 |
| 1 contracts | [repark-connector-api](../../crates/repark-connector-api/map.md) | What a table source or sink offers: catalogs, scans with pushdown that returns the remaining filter, splits, statistics, reported partitioning, writers that return commit messages, row-level changes. | F0 |
| 2 front ends | [repark-parser-spark](../../crates/repark-parser-spark/map.md) | Spark SQL text to plan spec, by our own lexer and parser written rule for rule from Spark's grammar, with a position on every node. | F0 |
| 2 front ends | repark-dataframe-spark | PySpark-shaped DataFrame and Column operations that build the same plan spec. | planned |
| 2 front ends | repark-parser-ansi | ANSI SQL text to plan spec; a second dialect is a second parser and a second `repark-semantics-*` crate. | planned |
| 2 front ends | repark-dataframe-polars | Polars calls to plan spec. | planned |
| 3 analysis | [repark-analyzer](../../crates/repark-analyzer/map.md) | The machinery of binding: the scope stack, visibility flags per clause, id allocation, type checking driven by tables, and the checks that raise analysis errors. | F0 |
| 3 analysis | [repark-semantics-spark](../../crates/repark-semantics-spark/map.md) | Spark's rules in one findable place: lookup order, the ANSI coercion and cast tables, store assignment, output column names, which error wins. | F0 |
| 3 analysis | repark-semantics-ansi, repark-semantics-polars | A second dialect is a second `repark-semantics-*` crate and a second parser. | planned |
| 4 planning | repark-lowering | The rewrites that give SQL features their meaning: correlated subqueries to joins, INTERSECT, EXCEPT and DISTINCT, row changes into copy-on-write and merge-on-read plans, surface functions into their kernels. | planned |
| 4 planning | repark-optimizer | Optional rewrites that never change a result or an error: passes declared with their order as data, pushdown negotiation, statistics with error bars, join ordering. | planned |
| 4 planning | repark-physical-planner | Chooses algorithms, splits aggregates into partial and final, satisfies every operator's properties by inserting exchanges and sorts in one pass, and cuts fragments. | planned |
| 5 execution | repark-kernels | Vector kernels with Spark's exact behaviour: checked arithmetic, decimals, casts, strings, dates, hashing, row encoding. | planned |
| 5 execution | repark-fn-numeric, -string, -datetime, -nested, -semi, -cast, -aggregate | The function library, one crate per family. A function is a declaration plus a kernel. | planned |
| 5 execution | repark-expr | Compiles a bound expression once into a flat program and runs it on batches, with errors where Spark raises them and errors as values for the try_ family. | planned |
| 5 execution | repark-memory | One budget every operator reserves against. A reservation waits when memory is short, and operators spill. | planned |
| 5 execution | repark-exec | The operators: scan, filter and project, join, aggregate, sort, window, the row-change writers. Push-based, with shared and per-thread state. | planned |
| 5 execution | repark-exchange | Moves partitioned batches between pipelines: in memory, or spooled to disk or object storage, with Spark-compatible partitioning. | planned |
| 5 execution | repark-runtime | Runs pipelines over morsels across cores with backpressure and cancellation. CPU work runs on our scheduler; tokio is for I/O. | planned |
| 6 storage | repark-connector-files | Parquet, CSV and JSON on object storage: many-file scans, column mapping by field id, pruning, late materialization. | planned |
| 6 storage | repark-connector-iceberg | Iceberg v2 and v3 over our fork: scans with deletes applied, copy-on-write and merge-on-read writers, one commit with conflict validation. | planned |
| 6 storage | repark-connector-memory | In-memory tables, and the reference row-change table the DML tests run against. | planned |
| 6 storage | repark-connector-jdbc, repark-cdc | Named in the layout; their job sentences come with their units. repark-cdc keeps its name from the 2026-10-01 layout. | planned |
| 7 assembly | repark-catalog | The session's catalogs, current namespace, temporary views, functions and variables. | planned |
| 7 assembly | repark-engine | The only crate that knows every stage: session, query lifecycle, EXPLAIN, and a coordinator of one that runs a plan in-process. | planned |
| 8 cluster | repark-cluster-proto | The messages between coordinator and workers. | planned |
| 8 cluster | repark-coordinator | Stages, task placement, retries, re-planning from exchange statistics, the single commit, runtime filters. | planned |
| 8 cluster | repark-worker | Runs one fragment on one partition and reports back. | planned |
| 9 doors and bindings | repark-server | The network door: Spark Connect first. | planned |
| 9 doors and bindings | repark-python | The bindings; the crate exists today and keeps its place in the tiers until its door moves. | exists |
| beside the rings | [repark-testkit](../../crates/repark-testkit/map.md) | Plan builders, plan matchers, the golden-file runner, the differential runner against Spark and against the old path, and the verification modes. | F0 |
| beside the rings | [repark-bridge-datafusion](../../crates/repark-bridge-datafusion/map.md) | Temporary. Hands a bound plan to DataFusion with columns named by id, and lets the new engine call today's functions until each family is re-homed. The only new crate allowed to name DataFusion. | F0 |

The four planned crates of the layout ruled on 2026-10-01 (repark-io, repark-spark-dialect, repark-cdc,
repark-crawler) are replaced by this structure except repark-cdc, which keeps its name. Today's eleven crates
stay until their door moves; new crates take new names so old and new are never confused. repark-batch waits
for stage S4, because nothing before execution uses a batch.

## Twelve rules, each with a gate

A rule without a mechanical check decays. Each rule names what enforces it, and whether that gate exists once
F0 has merged.

| Rule | What it says | Gate | After F0 |
|---|---|---|---|
| 1. A name is bound once | Only front ends and the analyzer depend on the plan spec. The logical plan has no type that holds a column name. | The type system and the crate-graph gate. | The crate-graph half exists: only rings 2 and 3 and the test kit may depend on `repark-plan-spec` (`make check-crate-dag`). The type half arrives with unit F4. |
| 2. Meaning is never optional | If an answer depends on a rewrite, the rewrite is in lowering. | A CI run with the optimizer off must give the same answers and errors. | Not yet: stage S3. |
| 3. An error is never moved | The optimizer does not reorder, merge or drop an expression that can fail unless a proof travels with the rewrite. | Functions declare "can fail"; error-parity cells against Spark. | Not yet: the declaration arrives with unit F5. |
| 4. Contracts are small and hold no behaviour | Ring 1 crates contain types, traits, validators and printers only. A trait is split by role before it passes about ten methods. | A line ceiling on ring 1 crates and a method count per trait. | Exists: `make check-engine-size`. |
| 5. Dependencies point down, and every edge is declared | A new edge fails the build until it is written down with its reason. | `check-crate-dag`, which RePark already runs. | Exists, with the rings: `make check-crate-dag`. |
| 6. DataFusion appears in one crate | No new crate names a DataFusion type in its code or its public interface, except the bridge. | A dependency check per crate; at the end, the lockfile. | The per-crate check exists: `make check-engine-datafusion`. The lockfile check is stage S5's exit. |
| 7. State is passed, never ambient | No thread-locals and no global settings. A query carries its settings snapshot and its session. | A ban on thread-local and static mutable state in engine crates. | Exists: `make check-engine-state`. |
| 8. Plans are data | The physical plan names functions by id, types by signature and tables by handle, so it can be sent to another machine. | A CI run that serializes and reloads every physical plan before running it. | Not yet: the physical plan comes after stage S2. |
| 9. Every stage checks its output | Each plan has a validator. No pass matches a plan node with a catch-all arm, so a new node kind fails to compile until every pass has decided what to do with it. | The validator runs after every pass in tests; a lint bans catch-all arms on plan types. | The lint half exists: `make check-engine-match-arms` and clippy's `wildcard_enum_match_arm` denied in every engine crate. Validators arrive with units F3 and F4. |
| 10. One engine at the end | The old path is a migration aid. Its list of statements only shrinks, and each door has a removal date. | The skip list is a tracked file whose size may not grow. | Not yet: the route table arrives with unit B1. |
| 11. No feature flag changes an answer | Cargo features only switch heavy optional dependencies. | Review of every new feature. | Review. |
| 12. Small, wide, and named for the job | No crate called common, core or utils. Files stay under the existing 1,000-line ratchet, a crate splits before 40,000 lines, and the longest dependency chain stays at ten or fewer. | The file-size ratchet, a crate-size check, a chain-length check in the crate-graph gate. | Exists: `make check-rust-file-size`, `make check-engine-size`, and the chain and name checks in `make check-crate-dag`. |

What each gate script does, including what it does about string literals and `#[cfg(test)]` modules, is in
[scripts/map.md](../../scripts/map.md).

## Where an engine crate's reasons live

Code comments are banned in this repository, doc comments included. Two of clippy's pedantic lints ask for
a doc section on a function that can fail or panic (`missing_errors_doc`, `missing_panics_doc`), which no
engine crate can give, so every engine crate allows those two at crate level in its `lib.rs`, beside the
denial of catch-all match arms. What a function refuses, and when it can fail, is stated in the crate's
contract, its `CONTRACT.md`.

## Single process and distributed are one design

The single-process engine is the distributed engine with one worker and an exchange that stays in memory.
Nothing in rings 0 to 7 knows whether a second machine exists.

- **Coordinator** (`repark-coordinator`, or `repark-engine` in one process): plans once, schedules, commits
  once. It parses, binds, lowers, optimizes and plans; workers never see SQL and never bind a name. It cuts the
  physical plan into fragments at exchanges and runs them stage by stage. It reads how many rows and bytes each
  exchange partition received, and can re-plan the stages that have not started: merge small partitions, split
  a skewed one, switch a join. It collects commit messages from writer tasks and makes the one Iceberg commit.
- **Worker** (`repark-worker`): loads the fragment, compiles its expressions, runs pipelines, writes its output
  partitions. A task's output is deterministic, so a failed task is run again and the first finished attempt
  wins. Writer tasks stage data files and return commit messages; they never change the table.
- **Exchange** (`repark-exchange`): memory in one process; spooled files on disk or object storage between
  machines. Spooled exchanges come first (owner, 2026-12-07): a stage finishes before the next reads it, which
  gives retry, statistics for re-planning, and workers that hold no state between tasks. A streaming network
  exchange for low-latency queries is a later transport behind the same interface.

| Decided on day one | Where it lives | Why now |
|---|---|---|
| Every physical operator states the distribution and ordering it needs and the partitioning it produces; one pass inserts exchanges | repark-plan-physical, repark-physical-planner | Local repartitioning between cores and a network shuffle become the same plan node |
| Aggregates, limits, top-N and distinct are planned as partial and final steps, with a serializable intermediate state | repark-function-api, repark-physical-planner | The split cannot be added to finished operators cheaply |
| The physical plan is serializable and versioned | repark-plan-physical | ClickHouse's column names differ between two builds of one query; ids and positions do not |
| Operators declare state that exists only at run time (thresholds, caches, runtime filters) | repark-plan-physical | A distributor can then strip or ship it |
| Writers return commit messages; one committer commits | repark-connector-api | The same protocol serves batch, retry and, keyed by epoch, streaming |
| Each operator and function has a determinism level; functions that depend on the partition take it as an input | repark-function-api | Retry needs to know what must run again |
| Sources report their partitioning | repark-connector-api | Joins on Iceberg bucketed tables can skip the shuffle |
| Analysis happens once, on the coordinator | repark-engine | ClickHouse ships SQL text to shards and two analyzers must then agree, which is the failure RePark has with DataFusion today |

Streaming and change data are built after the batch engine. Their seams are reserved now: a batch has room for
a change-operation column, the physical plan has a changelog property, and the sink protocol of "stage files,
then commit once per epoch, safely repeatable" is the batch commit protocol with an epoch added.

## Build order, side by side

Each stage ships on its own, is measured against Spark before the next starts, and leaves the product working.
DataFusion's role shrinks at each stage. Stages S0 to S2 are planned unit by unit in
[build-plan.md](build-plan.md).

| Stage | What is built | What a user sees | Exit gate | DataFusion's role |
|---|---|---|---|---|
| S0 | Foundation and contract crates, validators, the test kit | Nothing | Validators and serialization round trips pass; the crate-graph gate knows the new rings | Everything |
| S1 | The Spark SQL parser | Nothing; every statement in CI is parsed by both parsers | Every statement the suites hold parses or is refused as Spark does | Everything |
| S2 | The analyzer and Spark's rule tables, with the bridge | The name-capture family ends. Statements the analyzer covers reach DataFusion with id-named columns | 0 wrong cells on the 337-cell grid and both verifiers' 593 cells; no scoreboard cell moves off Spark; the refusal rules of #1498 are deleted | Optimizes and executes |
| S3 | Lowering and the optimizer | Correlated subqueries and row changes follow Spark's rewrites | Optimizer off equals optimizer on; scoreboard and facade suite | Executes only |
| S4 | Execution for reads: operators, runtime, memory, exchange, file and Iceberg scans; function families re-homed one at a time | Reads run on the new engine door by door | Workload replay and scoreboard on the new path; cost against today's numbers | Statements on the skip list |
| S5 | Writes: row changes, MERGE, the commit | The Spark door runs without DataFusion | The AWS acceptance runs pass on the new path; the lockfile has no DataFusion crate; the bridge is deleted | None |
| S6 | Coordinator, worker, spooled exchange | A cluster | The same suites pass on a three-worker cluster, including with tasks killed mid-stage | None |
| S7 | The server and Spark Connect | Jobs submitted to a running RePark | The PySpark client's own tests | None |
| S8 | Streaming and change data | Change streams into Iceberg | Exactly-once tests with failures injected | None |

The order of S6 and S7 is open: the owner decides it when writes run on the own engine (owner, 2026-12-22).
The first target for S6 is Kubernetes on AWS (EKS).

This document gives no dates because none have been measured.
