# RePark's own query engine: the build plan for stages S0 to S2

This is a component plan. The stage numbers here describe the engine and are
independent of [product milestones](../../ROADMAP.md) and defect severity.
[Status](../../STATUS.md) identifies the active work. The [runtime diagram](../../ARCHITECTURE.md#the-engine-being-built)
shows the existing parser, analyzer and SELECT bridge running beside the serving path.

Use the tables below for technical dependencies and exit tests. The last column
preserves the original review classification. It grants no permission to merge.
The [delivery cycle](../../DEVELOPMENT.md#delivery-cycle) covers integration and
review. `make engine-check` exercises the engine crates. Changes that reach the
Spark router also need tests on the current serving path.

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

## Two gates for the rule tables

- **Integration** requires passing CI, declared dependencies, bounded behavior,
  conservative optimizer flags and a stored case for every known difference.
- **Switching** requires closing every reachable blocker, matching Spark output
  columns, a clean shadow comparison, independent challenges selected from actual
  workload use and the owner's decision for the statement group.

A finding gets one of three ratings, by rule:

| Rating | A finding of this kind |
|---|---|
| Blocks the merge | A crash or unbounded cost. An optimizer flag that claims more than the cautious value. A dependency the contract forbids. A difference hidden in the list of known differences. A seeded defect that no test catches. |
| Blocks the switch of a statement kind | A wrong accept, result type, nullability, conversion or output name on a form the corpus uses, counted by a script. |
| Card | The engine refuses or falls back where Spark answers. Error text differs. Any difference on a form the corpus never uses. |

A card is a named entry in the crate's list of known differences with both answers pinned, never an ignored
test. The crate's `CONTRACT.md` lists its open cards.

Use fresh generator seeds to compare with Spark. When a difference exposes a
missing case, extend the generator and retain the failing example.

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
- **2026-12-07.** The first distributed form runs stage by stage with spooled exchanges.
- **Not ruled.** Whether a licence notice in a ported file counts as a code comment, so nothing is ported from
  Sail; and how results that depend on Spark's partitioning are treated (`monotonically_increasing_id()`,
  `rand(seed)`, `spark_partition_id()`).

## Open proof obligations

A SELECT plan translated by the bridge establishes neither row equivalence nor
the ability to commit a row change. Each switch needs the corresponding workload
comparison and write evidence in [the roadmap](../../ROADMAP.md).
