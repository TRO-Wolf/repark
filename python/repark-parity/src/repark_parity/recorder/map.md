# map — python/repark-parity/src/repark_parity/recorder

## Purpose

The Spark recorder (engine unit F6a, 2026-12-07): reads cell requests, asks a pinned Spark 4.1.2, and writes each
answer in the one stored form with its provenance and a digest. The form, the kinds of answer and the Rust reader are
the contract of [../../../../../crates/repark-testkit/map.md](../../../../../crates/repark-testkit/map.md) ("Notes for
the next unit"). Run it through the lane's Spark wrapper:
`PYTHONPATH=python/repark-parity/src python -m repark_parity.recorder record|check|verify <requests> <answers>`.

## Contents

| File | Role |
|---|---|
| `form.py` | escaping (as `repark_error::text::escape`), blocks, request parsing and checks, the SHA-256 digest, `seal` and `check_answer` |
| `values.py` | a Spark type or value in `repark-types`' stored text form; shortest float text with sign and NaN bits; `canonical_rows` |
| `provenance.py` | `effective_settings` (only settings unlike Spark's default; the session zone always; places as `<warehouse>`), the answer's head |
| `jvm.py` | reading Spark's JVM objects: types, internal values, the refusal's condition, parameters and context, Spark's own sort rule |
| `binding.py` | the `binding` kind (unit A1): each projected item and filter of the analyzed plan, every column as its ordinal in the one relation read, each extraction a step |
| `session.py` | starting Spark (the scoreboard's `start` and pin, the Iceberg jar checked against `_oracle_pins.py`), one cell per fresh session, catalog and warehouse, the asker of each kind |
| `cli.py`, `__main__.py` | `record` (never overwrites silently), `check` (no Spark), `verify` (asks again, writes nothing) |

## Invariants and reasons

- **Imports no pydantic.** It runs in the Spark interpreter, which has none (as `scoreboard/engine.py`); records are
  `TypedDict` and plain values.
- **One process per static setting.** Cells without the catalog run in a JVM without Iceberg's SQL extension, which
  changes the parser; cells with it in a second one. Each cell gets `newSession()`, its own warehouse, and the default
  namespace emptied after it, so no cell sees another's tables.
- **Values from the JVM, not from Python.** Rows are read as Spark's internal values (`executeCollect`), so a float,
  a decimal's scale, a collation, a CHAR length and a TIME precision are kept. The printed `literal` is Spark's own
  `Literal.sql` of the whole row, built on the JVM.
- **Analysis alone.** `columns` and `binding` run `analyzer.executeAndCheck` on the parsed plan: no command runs,
  no job starts. The relation `binding` numbers columns in is the first node under the `Project` and `Filter`
  nodes (a `SubqueryAlias`), so a table, a view and an alias list read alike.
- **A cell leaves no catalog behind.** The cleanup returns to `spark_catalog.default` first, since a setup may
  run `USE` (unit A1: a `USE ice.ns` cell made the cleanup drop the Iceberg namespace and fail the run).
- **A failure is the cell's.** A refused setup, a value the form cannot hold (a non-null variant or geometry) or a
  recorder error becomes `outcome unrecorded` with its reason; the run goes on.
- **Rows order.** Kept when the analyzed plan is sorted by Spark's `isSemanticallySorted` rule, else sorted by the
  stored text of each row.

## Pointers

- Up: [../map.md](../map.md)
- Tests: [../../../tests/recorder/map.md](../../../tests/recorder/map.md)
