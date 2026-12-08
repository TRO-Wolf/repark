# repark-testkit: how the engine crates are tested against Spark and against today's path

**Beside the rings (support) of RePark's own engine.** Status: the function lookup's module (engine unit F5a) and the stored answers, the golden-file runner and the plan-spec matchers (engine unit F6a) on F0's skeleton; F6b and B1 are to come.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

Give every engine crate the same tools to say what a plan should look like, to compare with what Spark 4.1.2
answered, and to compare with what today's path answers. A unit's exit test is written with these tools, so the
tests of thirty units read alike.

## What it owns

- **Plan builders:** short ways to build a plan spec or a logical plan in a test.
- **Plan matchers:** compare two plans by structure, with column ids compared up to renaming, and say where
  they first differ.
- **The golden-file runner:** runs a directory of cases, compares with the stored answers, and prints a diff a
  person can read.
- **The stored Spark answers and their reader.** An answer is stored with its provenance: the Spark version,
  the settings, the statement, the recorder's version, and when it was recorded.
- **The recorder's contract.** The recorder itself is a Python script in the parity harness, because it drives
  PySpark; it asks Spark and writes answers in the stored form. This crate defines that form and reads it.
- **The differential runner:** the same statement through the new front and through today's path, compared.
- **In-memory implementations** of the function lookup and of a catalog, for tests.
- **Verification modes:** run a suite with the validator after every pass, or with every plan serialized and
  loaded back before it is used.

## What must always hold

1. **Test-only.** An engine crate depends on this crate as a `dev` dependency and never as a product
   dependency. The crate-graph gate holds this.
2. **A stored answer has provenance,** and is written only by the recorder. A stored answer that was edited by
   hand fails a check, so nobody can make a test pass by changing what Spark is said to have answered.
3. **Spark's own test files are read, not copied.** Cases that come from Spark's test inputs are read from a
   scratch clone when the nightly runs. No file of Spark's enters this repository.
4. **Matchers are exact about what they ignore.** A matcher that compares up to renaming of ids ignores only
   that, and says so in its name.
5. **Deterministic.** The same inputs give the same result and the same diff, in any order and at any degree of
   parallelism.
6. **A gate is proven.** A new check ships with a deliberately wrong change that makes it fail, as the testing
   contract requires.

## What it may depend on

The ring 0 and ring 1 crates: `repark-plan-spec`, `repark-plan-logical`, `repark-function-api`,
`repark-connector-api`, `repark-types`, `repark-conf` and `repark-error`. No outside crate today; one is asked
of the owner by name in the unit that needs it.

## What it must not contain

- Anything a shipped crate needs at run time.
- A Spark answer that was not recorded, a tolerance that is not stated, or a retry.
- A dependency on DataFusion (rule 6). The differential runner calls today's path through the facade, from the
  outside.

## Exit tests

- **F5a and F5b, one module each, built with the lookups they test:** the function lookup's suite and the
  in-memory function lookup (F5a); the catalog lookup's suite and the in-memory catalog (F5b). Each in-memory
  implementation passes its suite.
- **F6a:** the recorder reproduces 20 cells of the 337-cell binding grid from Spark exactly. A hand-edited
  answer is caught. The plan-spec matcher finds a seeded difference and names its place.
- **F6b,** after the logical plan (F4): builders and matchers for the logical plan, with column ids compared up
  to renaming, and the verification modes.
- **B1:** the differential runner, built with the bridge it calls today's path through.

## Ideas this follows

Trino's plan matchers and shared connector suite; DuckDB's verification modes; Flink, which runs one test
program three ways; Sail's gold files that hold Spark's exact error text (read as a reference, not copied).

## Notes for the next unit

Not contract text.

| Module | Unit | Holds |
|---|---|---|
| `src/function_lookup.rs` (tests in `src/function_lookup/tests.rs`) | F5a | `MemoryFunctions`, the in-memory `FunctionLookup` (built-ins before session functions, one id once); `run_suite(&dyn FunctionLookup)`, the lookup's suite of 16 cases with Spark's condition and rendered message, measured on Spark 4.1.2 on 2026-12-07 (the cells are in `repark-error`'s `tests/fixtures/cells.txt`); `suite_declarations()`, the `upper`, `round`, `mask` and session `upper` the suite resolves. Every later lookup runs `run_suite` over a lookup that holds `suite_declarations()`. |
| `src/stored.rs`, `src/stored/` (`lines.rs`, `answer.rs`, `refusal.rs`; tests in `src/stored/tests.rs` and `tests/`) | F6a | `AnswerSet::load(requests, answers)`: the stored form's reader; `Answer` with `provenance()`, `request()`, `error()`, `tree()`, `columns()`, `rows()`, `printed_type()`, `printed_literal()`, `facts()`; `SparkError` (`condition()` as `repark_error::Condition`, `parameters()`, `context()`, `engine_error()`); `Rows::matches(&[Vec<Scalar>])`, in order only when Spark kept one, each value by exact identity (`Scalar::is_identical`, bits and the whole type). |
| `src/digest.rs` | F6a | `sha256`, `sha256_hex`, tested against FIPS 180-4's vectors. |
| `src/golden.rs`, `src/golden/diff.rs` | F6a | `golden::run(dir, &bless, render)`: cases `NAME.txt` (input, blank line, expected) in name order; `Report` prints a line diff (`- golden`, `+ now`). |
| `src/plan_match.rs` | F6a | `same_plan` (everything) and `same_plan_ignoring_positions` (only `@START-STOP/LINE:COLUMN` spans) over any `Text` value; `same_printed*` over printed text. `PlanDifference::path()` names the first difference, as `Query.query/Filter.condition/Binary.right`, or a `[i]` list element. |
| `src/source.rs` | F6a | `Source::new(text).at("x")`, `nth`, `after`, `all`: a plan-spec `Origin` from a fragment of the statement, in characters. |
| `src/failure.rs` | F6a | `KitError`: every reader, runner and helper failure, a message that names the cell or the case. |
| `tests/fixtures/*.requests.txt`, `*.answers.txt` | F6a | 204 cells of Spark 4.1.2, recorded 2026-12-07: `grid` (20 cells of the 2026-12-06 binding grid), `analysis` (40, facade and scoreboard corpus statements), `rows` (44), `verdicts` (30), `printed` (52), `tables` (10, MERGE among them), `facts` (8); unit A1 added `binding` (6 cells of its grid). |

**The stored form.** UTF-8, one fact per line: a key, a tab, fields escaped by `repark_error::text::escape`. A cell is
`cell ID` .. `end`. A type, field or value is one field in `repark-types`' stored text form. A request: `kind K`,
`entry E` (verdict: `statement`, `expression`; printed: `type`, `literal`), `setting KEY VALUE`*, `catalog iceberg`?,
`setup SQL`*, `question TEXT`, `read TABLE` (table only). An answer: `request SHA256`, `spark`, `iceberg`?, `recorder`,
`recorded` (UTC), `setting KEY VALUE`* (only those unlike Spark's default, the session zone always, places as
`<warehouse>`), `catalog ice iceberg hadoop`?, the request's `kind`, `entry`, `setup`, `question`, `read`, then
`outcome answered|refused|unrecorded`, the body, `digest SHA256`, `end`. The order is fixed; the reader refuses another.

**The kinds.** `verdict`: Spark's parser alone, `tree` lines (`treeString`, `#N` as `#x`). `columns`: the analyzer
alone, `column FIELD` + `printed SIMPLE CATALOG SQL`. `rows`: the query run, columns, `order kept|sorted` (Spark's own
golden rule on the analyzed plan), `row V...` + `literal` (Spark's `Literal.sql` of the row). `table`: the change run,
then the table read, rows sorted, after a refusal too. `printed`: `type T` or `value V` + `literal`, with
`printed SIMPLE CATALOG SQL NAME`. `facts`: `fact NAME VALUE` (`setting KEY` today). `binding` (unit A1): the
analyzer alone, `columns`' lines, then `bound E` per projected item and `where E` per filter, each column as
`(col N)`, its ordinal in the one relation read, each extraction a step (`field`, `fields`, `item`, `value`);
read by `Answer::binding()` (`Binding`: `columns`, `bound`, `filters`). `typing` (unit A2, `src/stored/typing.rs`):
entry `unary`, `binary` or `ternary`; `column FIELD` per population column, then `tuple I,J MODES` with
`typed TREE TYPE NULLABLE NAME`, `refused CONDITION k=v...` or `unheld REASON`, `MODES` being `both`, `ansi` or
`legacy`; read by `Answer::typing()` (`Typing`: `columns`, `tuples`, `find(tuple, ansi)`). A refusal: `python`, `java`,
`condition`, `sqlstate`, `template`, `parameter`*, `context fragment|position`, `object`, `fragment`, `summary`,
`message`, `shown`. `unrecorded` with a `reason` is a failure the recorder kept; a test that reads it gets an error.

**A unit adds a cell in three steps.** 1. A block in its `<set>.requests.txt`. 2. Through the kit's Spark wrapper:
`PYTHONPATH=python/repark-parity/src python -m repark_parity.recorder record <set>.requests.txt <set>.answers.txt`.
3. In a test: `AnswerSet::load(&requests, &answers)?.get("id")?.rows()?`.

**What the digest protects against.** `digest` is SHA-256 over the answer's lines before it; `request` is SHA-256 over
the request block. The reader checks both every time, so an answer, its provenance or its copy of the request edited by
hand, a deleted digest, a stale answer after its request changed, a missing answer and an orphan answer are each an
error that names the cell. A deliberate forger can recompute a checksum: the second line is `verify`, which asks Spark
again and compares, run by the nightly over a sample.

**Commands.** `record` (writes only a new file; an unchanged cell keeps its bytes; a changed answer prints both and goes
to `.new`, exit 1, unless `--replace`), `check` (digests and binding, no Spark), `verify` (asks again, writes nothing);
each takes `--only ID,ID`. Golden files: a test passes `golden::bless_list(std::env::var("REPARK_GOLDEN_BLESS").ok()
.as_deref())`; only the named cases are rewritten, and a name that is no case is an error.

**Measured, not followed (cards).** `Scalar::sql` differs from Spark's `Literal.sql` in three cells, kept by name in
`PRINTED_UNLIKE_SPARK`: Spark appends `typeName.substring(6)` to a CHAR or VARCHAR value (`'ab  ')`, `'ab'r(5)`), and
prints a TIMESTAMP in the session zone where `repark-types` prints UTC (`rows.session_zone`).
| `src/catalog_lookup.rs` (`fixture.rs`, `suite.rs`, `tests.rs` beside it; cells in `tests/fixtures/catalog_lookup.tsv`) | F5b | `MemoryCatalog`, an in-memory set of catalogs that implements both `Catalog` (ready futures) and `RelationLookup`: `Style::Session` folds names when case-insensitive and takes one namespace part (`REQUIRES_SINGLE_PART_NAMESPACE`), `Style::Iceberg` is exact and reads `branch_`, `tag_`, `snapshot_id_` name parts; snapshots with commit times, branches, tags, `commit` for a new snapshot, temporaries. `suite_catalog()` is the suite's fixture (`spark_catalog.default.t`, `.sdb.t`, view `pv`; `ice.ns.t` at two snapshots with branch `b` and tag `tg`, `mor`, `mixed`, `t3`, `sorted`, `ice.other.t`; temporary `t`, `tv`, global `gv`). `run_suite(&dyn RelationLookup)`, 60 cases, each citing its Spark 4.1.2 cell (154 cells recorded 2026-12-07, checked by `every_case_cites_what_spark_answered`); a found table is also scanned and validated with its field ids. The suite passes over the catalog and over a `Descriptions` loaded from it; a view body loads in a next round under `Context::inside` (measured: `pv` reads the table `t`, never a later temporary `t`). |
