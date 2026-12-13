# Contract: repark-testkit

The navigation map of this crate is [map.md](map.md).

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
- **Generated cells.** The recorder's generator draws function calls from a seed and from the stored corpus
  forms. Every generated cell where the engine differs from Spark is a stored row with both answers, and the
  count of cells refused as not supported yet is stored for every set, so a change in either direction fails a
  test.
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

## Open cards of the function families

Rated by the rule in [the build plan](../../docs/engine/build-plan.md#two-gates-for-the-rule-tables). Each
recorded difference is a named row in `tests/families/known.rs` with its cells and both answers pinned.

| Card | Kind | What |
|---|---|---|
| FN1-S1-3 | accepts where Spark refuses | `lag(x, -2147483648)` under ANSI. |
| FN1-S1-4 | accepts where Spark refuses | `approx_count_distinct` with an invalid second argument. |
| FN1-S1-5 | refuses where Spark answers | `rank(x)`, `dense_rank(x)`, `percent_rank(x)`. |
| FN1-S1-9 | answers another type | `round(d, '2<DEL>')` in legacy mode. |
| FN1-S2-1 to S2-4 | error text | `ntile(CAST(NULL AS INT))`, `lag(x, true)`, one non-numeric type in arithmetic functions, `to_number(x, column)`. |
| FN1-C1 | refuses where Spark answers | A foldable argument that is not a literal (`round(d, 1 + 1)`, `ntile(1 + 1)`) is refused by name. |
| FN1-C2 | fixture | The cleaned stored answers still hold stage and task numbers that change with each recording. |
| FN1-not-yet | test gap, close before any switch | The cell comparison skips a cell the engine refuses as not yet supported, so a declared form that falls back to "not yet" fails no test. Only set `f3` is guarded. |
| FN1-median | shape | `median` in `OVER` is refused by Spark; the aggregate shape has no field for it. |
| FN1-sets | not yet | Array set functions over non-arrays stay not yet supported. |
| DTT1-C1 | refuses where Spark answers | `make_timestamp(date)` and `try_make_timestamp(date)` with one argument fall back by argument count; Spark takes them (time `00:00:00`, `TIMESTAMP`). Cells `dtt1.N175`, `N179`, `N238`. |
| DTT1-C2 | falls back where Spark refuses | Wrong argument counts of the `make_timestamp*` family (three arguments to `make_timestamp_ntz` and `try_make_timestamp_ntz`; 0, 4, 5, 7 or 8 elsewhere) fall back by argument count where Spark refuses `WRONG_NUM_ARGS.WITHOUT_SUGGESTION`. Cells `dtt1.N035` to `N043`, `N174` to `N190`. |
| DTT1-C3 | refuses where Spark answers | `spark.sql.timestampType=TIMESTAMP_NTZ` falls back at the settings gate; the `make_timestamp*` rules hold under both kinds (`dtt1.N233` to `N246`). |
| DTA1-C1 | error text | 12 stored differences moved from not yet to Spark's condition `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` (for example `g1.s1.d2319`, `d3113`, `d3994`), and they still differ in how a typed NULL argument is printed in `inputSql` and `sqlExpr` (`NULL` against `CAST(NULL AS <type>)`), the stored rendering class other rows already have. Found by the round's first check. |
