# repark-testkit: how the engine crates are tested against Spark and against today's path

**Beside the rings (support) of RePark's own engine.** Status: the function lookup's module (engine unit F5a) on F0's skeleton; the rest is unit F6.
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
