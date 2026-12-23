# RePark's own query engine: the build plan for stages S0 to S2

> Historical context. For current priorities see [STATUS](../../STATUS.md#now).
> Earlier assignments and review procedures have been retired.

Thirty units to our own parser and analyzer, one door at a time: what each unit makes, the test that says it
is done, the order two agents work in, and where the owner's word is needed. Stages S0 to S2 are planned in
detail and the later ones in outline. The structure being built is [architecture.md](architecture.md).

**Status.** Unit F0 (the skeleton and the gates) is the first unit; nothing else is built. Figures marked as
estimates are estimates.

## The plan on one screen

- **Thirty units in three stages.** Seven build the foundation and contracts, eight build the parser, fifteen
  build the analyzer, Spark's rule tables and the bridge to DataFusion. The last four of those are the switches
  that move a kind of statement to the new front.
- **Twelve crates.** Nothing before execution uses a batch of data, so repark-batch waits for stage S4.
- **The contract comes before the code.** Each crate's `map.md` is its contract: the types, what must always
  hold, and the test that proves it. A lane builds to that. Code comments are banned, so that file is where the
  reasons live.
- **Spark decides every answer.** Each unit is measured against Spark 4.1.2 before it merges. The parser has to
  agree with Spark's parser on every statement our tests run.
- **Shadow first, then switch.** The new front runs beside the old one and is compared before it answers
  anything. A statement kind then moves by changing one line in a tracked table, and moves back the same way.
- **Engine crates have a CI job of their own.** Most of these units touch crates that no door calls yet, and
  they are checked in a few minutes by that job.

## CI and CD

The CI speed program's packets are on main: cache hygiene and a nightly-only wheels workflow (packet 2, #1500),
the folded integration test binaries (packet 5, #1502), path filters that run only the jobs a change can affect
(packet 3, #1503), the sharded nightly live-Spark comparison (packet 6 part A, #1504, #1511), and shorter Rust
and wheel jobs on code pull requests with one clippy run (packet 4, #1507, #1513).

Unit F0 adds the engine's own job on top of them. A change under an engine crate's directory runs the engine
jobs and not the old Rust jobs or the wheel jobs, as long as no crate that exists today depends on that engine
crate; `scripts/check_ci_path_filter.py` holds that condition. The old Rust jobs no longer compile the engine
crates, so they do not grow as the engine grows. Since the bridge crate brought DataFusion in (B1b-2a), the
engine crates run in two jobs, each with its own cache: `engine crates (fmt + clippy + test)` over every engine
crate but the bridge, and `engine bridge crate (fmt + clippy + test)` over the bridge alone, which compiles
DataFusion. Both report through the required `Rust test (workspace)` check, which fails when either should have
run and did not succeed. The single job's time, cold and warm, was measured on F0's pull request.

## How the work is run

- **The contract comes first.** Each crate has a `CONTRACT.md` that states its one job, its public types, the
  invariants, what it may not depend on, and its exit test. The orchestrator writes it and it merges before the
  code. A lane then reads its own contract and the ring 1 contracts, which keeps what an agent must load small.
- **Three sources of truth.** Spark 4.1.2 on the measuring machine. Today's RePark, to prove that nothing moved
  off Spark. Spark's own test files, read nightly from a scratch clone and copied nowhere: 333 SQL inputs, and
  327 files that hold Spark's analyzed plans, which test an analyzer directly.
- **Shadow before switch.** The parser is run over every statement the suites execute and compared with Spark's
  parser. The analyzer is run the same way and its output columns compared. Neither can change an answer while
  it is in shadow.
- **One tracked route table.** A file lists each statement kind as old, shadow or new, and the constructs that
  still fall back. Fallback is decided during analysis, before any file is written. The list of fallbacks may
  only shrink, and each kind carries a date by which its old route is deleted.
- **Every gate is proven.** A new check is merged with a deliberately wrong change that makes it fail, as the
  testing contract already requires. A rule that cannot be shown to fail is not counted as a gate.
- **Measure, then build.** Each stage opens with a step 0 that measures on Spark and reads the same piece in
  Spark's source and in Sail, as the Sail rule requires. Reading is all it does. Nothing is ported.

## Who merges what

| Class | Covers | Merges on |
|---|---|---|
| green | Crates no door calls, and wiring that leaves every statement on its old route | Green CI, the unit's exit test, and the orchestrator's review of its public interface |
| verifier | The type core and Spark's rule tables | The above plus one fresh Opus 5.5 critic and the merge gate below |
| owner | The layout and the lockfile, every switch of a statement kind, and anything on the write path | The owner's word. Write-path units also get the verifier, and the write switches need the AWS acceptance runs. |

## Stage S0: foundation and contracts

Seven units. A user sees nothing. At the end, the plan types exist, they check themselves, and the test kit can
ask Spark a question and store the answer.

| Unit | Builds | Done when | Class |
|---|---|---|---|
| F0 | Skeleton and gates. Twelve crate directories, each with its contract. The rings in the crate-graph gate. The new rule gates: no DataFusion below the bridge, no catch-all match on a plan type, no thread-local or global state, size limits. The engine CI job. | Each gate fails on a seeded violation. The engine job's time is measured. | owner |
| F1 | repark-error and repark-conf. Errors as data with Spark's class, SQLSTATE, message and query position. Settings declared once; a query takes a snapshot. | A rendered message equals Spark's text for a first set of 30 conditions measured on Spark, the name-capture errors among them. Every Spark setting RePark reads today is declared. | green |
| F2 | repark-types. Spark's types, schemas with field ids, scalar values, and the Arrow mapping with a table of what Arrow cannot hold. The interval field range that caused the G9-003 failures is kept here. | For a generated set of type texts, our three printed forms equal Spark's. Arrow round trip passes. | verifier |
| F3 | repark-plan-spec. The unresolved plan with a source position on every node, a stable printed form, and builders for front ends. | Serialization round trip. Every relation and expression kind of Spark Connect has a place. | green |
| F4 | repark-plan-logical. The bound plan: column ids, typed expressions, outer references with depth, the row-change operators, the validator, EXPLAIN. | One test per invariant in which a broken plan is rejected. Serialization round trip. | green |
| F5 | The analyzer's two lookups. The half of repark-function-api that declares a function, and the half of repark-connector-api that describes catalogs and tables. The halves that run things come with execution. | Every trait is under the method limit. An in-memory implementation passes the test kit. | green |
| F6 | repark-testkit and the Spark recorder. Plan builders and matchers, the golden-file runner, a script that asks Spark and stores the answer with its provenance, and the runner that compares against the old path. | The recorder reproduces 20 cells of the 337-cell binding grid from Spark exactly. | green |

## Stage S1: the Spark SQL parser

Eight units. A user still sees nothing. At the end, repark-parser-spark turns every statement our suites run
into a plan spec, or refuses it where Spark refuses it.

| Unit | Builds | Done when | Class |
|---|---|---|---|
| P0 | The statement corpus. Record every statement the facade suite sends, add the scoreboard's cells, and read Spark's 333 input files from the scratch clone. Run each through Spark's parser once. No product code. | The corpus is counted by statement kind, each with Spark's verdict: accepted, or the error class and position. | green |
| P1 | Words. The lexer, identifiers, literals, type names, intervals with their field range fixed at parse. | Each unit's slice of the corpus agrees with Spark on accept and reject. Printing a plan spec and parsing it again gives the same plan. | green |
| P2 | Expressions. Spark's operator precedence, casts, CASE, window specifications, lambdas, named arguments, parameter markers. | As P1. | green |
| P3 | Queries. SELECT and its clauses, joins, LATERAL, set operations, CTEs, grouping sets, PIVOT, sampling, time travel, hints. | As P1. | green |
| P4 | Row changes. Every INSERT form, DELETE, UPDATE, MERGE with all its clauses. | As P1. | green |
| P5 | DDL and commands, with the Iceberg extensions RePark supports today: procedures, branches and tags, partition fields, write order. | As P1. | green |
| P6 | Parse errors. Spark's error class, message and position for a statement it rejects. | Class and position agree on every rejected statement in the corpus. | green |
| P7 | The corpus job. CI parses every statement the suites ran in that run. The nightly asks Spark about statements it has not seen. A fuzzer feeds the parser broken text. | Full agreement on the corpus. No panic under fuzzing. | green |

Today the Spark door finds its statements with recognizers and rewrites that work on SQL text, ahead of a
general-purpose parser: about 86 such functions in 50 files, by a search on their names. They are deleted door
by door in S2 and later, as each statement kind moves.

## Stage S2: the analyzer, Spark's rules, and the bridge

Fifteen units. This is the stage a user notices: the name-capture family ends. At the end, `spark.sql()`
statements are bound by our analyzer and reach DataFusion with every column named by its id.

| Unit | Builds | Done when | Class |
|---|---|---|---|
| A0 | Step 0, in scratch only. Five probes of the bridge: id-named columns pass through today's session unchanged; DataFusion's own type coercion leaves a fully typed plan alone; a bound DELETE or UPDATE can be handed over as a plan and not as text; today's functions can be called by id; temporary views and cached frames can enter as relations. Also the list of every place SQL text enters DataFusion today. | Five written answers of yes or no with the evidence. A no changes the design of B1 or B2 before either is built. | green |
| A1 | Scopes and names. Tables, columns, struct fields, stars, aliases, and the names Spark gives output columns. The seven binding rules measured on 12-06 become one table. | The single-table rows of the binding grid. Output names equal Spark's on a measured grid. | green |
| A2 | Types. The result type of every operator and cast for every pair of types, with ANSI on and off, and how function arguments are converted. Stored as tables in repark-semantics-spark. | A grid of several thousand cells, measured on Spark by analysis alone with no query run: 0 cells off. | verifier |
| A3 | Relational shapes. Joins, aggregates, windows, set operations, CTEs, VALUES, generators. | Output columns equal Spark's for every corpus statement of these shapes. | green |
| A4 | Subqueries. Scalar, IN, EXISTS and lateral, with outer references carried by depth, and Spark's checks on what a correlated subquery may contain. | The subquery rows of the binding grid. Spark's subquery test files in the nightly. | green |
| A5 | Which error wins. When a statement is wrong in two ways, Spark reports one of them. The suggestion lists in "column not found" errors. | Error class equals Spark's on a measured grid of wrong statements. | green |
| A6 | Row-change binding. What each clause of DELETE, UPDATE and MERGE can see, column assignment and store conversion, and the hidden row identifier. | All 337 cells of the binding grid bind as Spark binds them. | verifier |
| B1 | The bridge for queries. A bound plan becomes a DataFusion plan with id-named columns and a final rename. Every statement stays on its old route; the new one runs in shadow and in a CI job of its own. | The whole facade suite passes with SELECT on the new route in that CI job. The fallback list is written down. Cost on the workload replay is measured. | green |
| B2 | The bridge for row changes. Bound conditions and assignments reach today's Iceberg write path as plans. | 0 wrong cells on the 337-cell grid and the two verifiers' 593 cells. No scoreboard cell moves off Spark. | owner |
| B3 | Fragments. `F.expr`, `filter("…")` and `selectExpr` are parsed and bound by the new front inside the frame's own columns. Today they go to DataFusion by a second route, which a review has missed before. | The fragment tests of the facade suite on the new route. | green |
| X1 | Switch SELECT. | One line in the route table. The old route's removal date is set. | owner |
| X2 | Switch DELETE and UPDATE. | As X1; the refusal rules of #1498 and the text rewrite behind the bug are deleted, and the AWS acceptance runs pass on the new route. | owner |
| X3 | Switch MERGE. | As X2. | owner |
| X4 | Switch INSERT sources. | As X2. | owner |

What S2 does not cover: DataFrame method chains such as `df.join(...).select(...)` keep building DataFusion
plans until repark-dataframe-spark exists in S3. DDL stays on its old route, because it has no binding problem
and moves with the writes in S5. The native door, `repark.sql()`, is not touched.

## Two seats, in this order

Two agents at a time. One seat builds the spine. The other builds tables, the corpus and the probes, which
touch different files. F0 runs alone because it edits the files every later unit shares.

| Step | Seat A, the spine | Seat B, tables and measurements | What this unlocks |
|---|---|---|---|
| 1 | F0 skeleton and gates | P0 statement corpus (scratch) | Every later unit stays inside its own directory |
| 2 | F1 errors and settings | F2 types | Everything |
| 3 | F3 plan spec | F6 test kit and recorder | The parser |
| 4 | F4 logical plan | P1 words | The analyzer |
| 5 | P2 expressions | F5 lookups, then A0 probes | The bridge's design is confirmed or changed |
| 6 | P3 queries | A2 type tables | End-to-end tests from SQL text |
| 7 | A1 scopes and names | P4 row changes | |
| 8 | A3 relational shapes | P5 DDL and commands | |
| 9 | A4 subqueries | P6 parse errors, P7 corpus job | Stage S1 exit |
| 10 | B1 bridge for queries | A5 which error wins | The first whole-suite comparison |
| 11 | A6 row-change binding | B3 fragments, X1 switch SELECT | |
| 12 | B2 bridge for row changes | Contracts for stage S3 | The name-capture family ends |
| 13 | X2, X3, X4 one at a time, each with its AWS runs | | Stage S2 exit |

The chain that sets the length is F0, F3, F4, A1, A3, A4, B1, A6, B2, X2. The parser's DDL and error units are
off it. The analyzer can start before the parser is finished because it reads plan specs, and its tests build
those with the test kit.

## How big this is

| Stage | Estimate, with tests | Measured sizes for scale |
|---|---|---|
| S0 | 30,000 to 40,000 lines | Sail keeps its plan spec, settings and errors in one crate of 8,156 lines |
| S1 | 18,000 to 25,000 lines | Spark's parser package is 8,134 lines of Scala on 3,204 lines of grammar. Sail's parser and its step to the plan spec are 15,141 lines of Rust. Databend's parser is 43,751. |
| S2 | 45,000 to 65,000 lines | Spark's analysis package is 38,995 lines. Sail's resolver is 53,099. |

That is roughly 90,000 to 130,000 lines. The estimates are estimates; the comparison sizes beside them are
measured. A forecast from the first five units' own numbers replaces them.

## Two gates for the rule tables

The owner ruled this on 2026-12-08, after two rule-table units failed two reviews each while no statement ran
through them.

- **The merge gate** holds code that no statement uses yet: CI is green, the contract's dependencies hold, no
  input a door accepts crashes or costs without bound, every known difference from Spark is a stored cell in the
  crate's list of known differences, and the optimizer flags (can fail, foldable, null-intolerant) say the
  cautious value. One critic checks the unit. A fix after the critic is small, and its check reads the diff.
- **The switch gate** is the owner's, at X1 to X4: every card that the statement kind can reach is closed, the
  output columns equal Spark's on the corpus (A3), the shadow run is clean (B1), and a fresh critic attacks what
  that kind uses, aimed by corpus counts.

A finding gets one of three ratings, by rule:

| Rating | A finding of this kind |
|---|---|
| Blocks the merge | A crash or unbounded cost. An optimizer flag that claims more than the cautious value. A dependency the contract forbids. A difference hidden in the list of known differences. A seeded defect that no test catches. |
| Blocks the switch of a statement kind | A wrong accept, result type, nullability, conversion or output name on a form the corpus uses, counted by a script. |
| Card | The engine refuses or falls back where Spark answers. Error text differs. Any difference on a form the corpus never uses. |

A card is a named entry in the crate's list of known differences with both answers pinned, never an ignored
test. The crate's `CONTRACT.md` lists its open cards.

The bar is written before the build. A seeded generator in the recorder asks Spark and compares; the builder is
clean on fresh seeds, and the critic uses new seeds and reads Spark's source for what a generator cannot reach.
A finding that shows a missing axis is added to the generator.

A build session covers about 50 functions or one rule table, and hands back at 300,000 tokens of context. Cost
grows with the square of a session's length.

Recorded answers stay in git, without stack traces, object ids or other text that changes with each recording,
under a ceiling of 50 MiB as git packs them.

## Stop rules

- **A probe says no.** If A0 finds that DataFusion will not take a row change as a plan, B2 is redesigned before
  it is built, and the owner sees the options first.
- **The parser stalls.** If queries are below 95% agreement with Spark on the corpus after P3 and one round of
  fixes, the hand-written approach goes back to the owner. The parser's only output is the plan spec, so
  replacing it touches one crate.
- **The fallback list is too long.** If more than one SELECT in ten still falls back after A1 to A5, X1 waits
  and the analyzer units are re-planned.
- **The new front is slower.** B1 measures cost on the workload replay. A slowdown outside today's noise holds
  X1.
- **A switch gives one wrong row on a write.** The route goes back to old the same day, by its one line. The fix
  happens off the route.
- **The review cap, behind the switch.** Build, one critic, one small fix with a check of its diff, then merge with
  cards. A unit that still has a finding that blocks the merge after that goes to the owner.

## After S2, in outline

These stages get their own plan at the S2 exit, from S2's measured numbers.

| Stage | Crates it adds | The question its step 0 must answer |
|---|---|---|
| S3 | repark-lowering, repark-optimizer, repark-dataframe-spark, repark-plan-physical | DataFusion's physical planner expects plans its own optimizer has shaped. Does the bridge hand it logical plans, or physical ones? |
| S4 | repark-batch, the execution ring, the file and Iceberg scans, the function families | Which function family moves first, and what the cost gate is against today's numbers. |
| S5 | The writers and the commit; DDL moves; the bridge is deleted | What happens to the native door, which is plain DataFusion today. |
| S6 to S8 | Cluster, server, streaming | As in [architecture.md](architecture.md#build-order-side-by-side). |

## The owner's rulings

- **2026-12-06.** The engine layout of [architecture.md](architecture.md) is the layout of record. Stages S0
  to S2 are the first unit of work. arrow-rs, parquet, object_store and the Iceberg fork stay. The new engine
  grows side by side with DataFusion. RePark writes its own Spark SQL parser, by hand, from Spark's grammar,
  with its own structure and names, and Spark is credited in the crate's contract and in `NOTICE`. Spark's
  test files are read from a scratch clone and none is copied. Single process first, with the distributed
  design in the same structure.
- **2026-12-06.** The lockfile may change for the workspace entries of the twelve new crates. Any dependency
  from outside the workspace needs the owner's word by name.
- **2026-12-06.** Once F0 merges, the old Spark door takes only wrong-write and lost-data fixes.
- **2026-12-06.** The merge classes above.
- **2026-12-07.** The first distributed form runs stage by stage with spooled exchanges.
- **Not ruled.** Whether a licence notice in a ported file counts as a code comment, so nothing is ported from
  Sail; and how results that depend on Spark's partitioning are treated (`monotonically_increasing_id()`,
  `rand(seed)`, `spark_partition_id()`).

## What this plan does not settle

- The bridge is designed and not yet proven. Handing our fork's Iceberg provider a row change as a plan is
  specific to RePark and is A0's first probe.
- The corpus is not counted yet. How many distinct statements the facade suite sends is P0's first number.
- The split between the analyzer and Spark's rule tables is fixed in A1's contract, when the first real rule
  has to be placed.
