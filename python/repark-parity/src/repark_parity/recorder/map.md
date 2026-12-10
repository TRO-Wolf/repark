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
| `jvm.py` | reading Spark's JVM objects: types, internal values, the refusal's condition, parameters and context (`#123` prints as `#x` in parameters, message and shown text), Spark's own sort rule |
| `binding.py` | the `binding` kind (unit A1): each projected item and filter of the analyzed plan, every column as its ordinal in the relation read (across a join's relations, left to right), each extraction a step; walks projections, filters, sorts, distincts, limits, aggregates and joins, each join as `(join <type> <condition>|none)`; the projection over a USING or NATURAL join (`Project.hiddenOutputTag`, passed by `session.py`) is walked through, not recorded, and its aliases render as their values; a `Cast` prints its type `(Cast X TYPE)`; an aggregate's grouping expressions are `(group ...)` lines, its calls `(aggregate <class> distinct|all <argument>...)` after them; a sort key is `(order <direction> <nulls> <value>)`, a distinct `(distinct)`; a renamed plain column, or an alias of an aggregate's list, is seen through; a `Window` node in the chain expands every alias of its projections, windows and aggregates, and only the first projection's items are recorded; a plan's subqueries are recorded after its `bound` lines: `(subquery <depth> <kind> <type> <nullable> outer <count>)`, then its own columns, items and filters as `(subquery <depth> column|bound|where ...)` lines, before the `where` lines; an outer reference is recorded as `(outer <the outer level's column>)` and each subquery lists its outer attributes as `(subquery <depth> outer ...)` lines; a WITH clause's common table expressions are walked through to the query under them (`unwrap_cte`); walks Generate nodes in the chain, a relation's ids are followed by each chain Generate's added columns, bottom first, and each Generate is `(generate <class> outer|inner <arguments> (output <name> <type> <nullable>)...)`; a Generate or Range under a relation's aliases and projections is recorded after the joins |
| `typing_kind.py` | the `typing` kind (unit A2): a template over the columns of a population view `p`, answered for every tuple (`unary`, `binary`, `ternary`) under both ANSI settings, once when they agree; the analyzed item with casts typed, or the refusal's condition and parameters, or `unheld` |
| `generator.py` | the seeded generator (unit GEN1): a SplitMix64 stream, so a seed and a count give the same bytes on every Python; per argument a kind (`column?` nullable column, `column`, `literal`, `null`, `foldable` = `coalesce(value)`), then a type of that kind (46 grid types and 28 nested types the stored cells use; a type name grammar `array<T>`, `map<K,V>`, `struct<[name ]T,...>`, `T?` a NULL member, `decimal(p,s)`, `string:COLLATION`, `ym:` and `dt:` intervals), then for a literal an ordinary value or an edge; the first draws take every declared name and argument count once; `form_calls` builds the stored corpus forms through the same `request_for`; a call with a TIME argument sets `spark.sql.timeType.enabled`; a nullable column keeps its type through `UNION ALL SELECT NULL` |
| `statements.py` | the statement generator (unit A3a); `STRUCT_SETS` and `every_struct_set()`, `WIDENED_STRUCT_SETS` and `every_widened_struct_set()`, `GROUPED_ORDERS_ALL` and `every_grouped_order_all()` (unit SET2), each through `_ask_in_four_settings`, enumerated with no draw; `UNIT_FORM_STATEMENTS`, `DATETIME_UNITS` and `every_unit_form()` (unit GR1): 31 questions over literals and pair views, each in both case and both ANSI settings |
| `sorting.py` | the sorted family: `statements --family sorted` |
| `aggregating.py` | the aggregated family (unit A3c): `statements --family aggregated`; each declared aggregate once over a type it takes and once over one it refuses (`each_function`); then `AGG_SHAPES` (keys, ordinals, paths, checks, calls, having, ordered, above, types) drawn from one stream; the world is the sorted pairs plus pairs for `1` and `named_struct('a', '')`; `HAVING_ORDERS` and `every_having_order()` (unit AGG2): 79 HAVING and ORDER BY forms over the pair views, both ANSI modes (of the 79, 7 call a per-row function, 1 calls `current_timestamp()`, 6 name a select alias that shares an input column's name); `GROUPING_SETS` (42 forms) and `every_grouping_set()` (unit GS1): each form over the pair views `p` and `q` in both ANSI modes, family `groupingsets` in `cli.py` (168 statements); the test is `test_the_groupingsets_family_writes_each_form_over_both_views_in_both_ansi_settings` |
| `joining.py` | the joined family (unit A3d): `statements --family joined`; the views `r` and `s` beside the pair views; every typing value against itself and two others in an equality join (`pairs`); drawn shapes `kinds`, `names`, `output`, `using`, `shapes`, `ctes`, `clauses`, `catalog`, `types`, and each join type between two views that are never null |
| `windowing.py` | the windowed family (unit A3e): `statements --family windowed`; `each_function` and `draw_windowed` (drawn shapes from one stream), then `every_frame`, `every_range_type` and `every_checked` (TWICE and CHECKED statements under both ANSI modes, after the range types, so earlier cell ids are unchanged), then `every_clause()` (`CLAUSE_CALLS` x `CLAUSE_FORMS`, `UNWINDOWED_FORMS` for the first `WINDOW_ONLY` calls, then `CLAUSED`), written after `every_checked`, so earlier ids stay; the world is `windowed_world`, the composed family's pair views |
| `subquerying.py` | the statement generator for subqueries (unit A4a): `statements --family subqueried` |
| `correlating.py` | the correlated family (unit A4b): outer references over the pair views, drawn from the seed stream; `every_outside()` gives each `OUTSIDE` form in both case and both ANSI settings, and `statements --family correlated` writes them after the pairs, so the ids of the cells before them do not move |
| `generating.py` | the generated family (unit A3f): `statements --family generated`; `draw_generated`, `every_function`, `every_form`, `generated_world`; pair views with b a JSON string |
| `session.py` | starting Spark (the scoreboard's `start` and pin, the Iceberg jar checked against `_oracle_pins.py`), one cell per fresh session, catalog and warehouse, the asker of each kind |
| `cli.py`, `__main__.py` | `record` (never overwrites silently), `check` (no Spark), `verify` (asks again, writes nothing), `generate SET SEED COUNT OUT` and `forms SET OUT` (write requests; no Spark); `statements` takes `--family relations`, `sorted`, `aggregated`, `joined`, `windowed`, `subqueried`, `correlated`, `generated`, `structs`, `widened`, `orderall`, `unitforms`, `havingorder` or `groupingsets` and `--longest`; the last six write their fixed sets, no draw |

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
- **A `typing` cell asks many questions in one session.** The population view is created once by the setup;
  the kind sets `spark.sql.ansi.enabled` itself and unsets it after. A cast is printed with its type and is
  marked when its eval mode is not the session's; a cast over an operator whose input already has the target
  type is dropped (Spark adds one after `timestamp + interval`), a cast over a column or literal never is.
- **A failure is the cell's.** A refused setup, a value the form cannot hold (a non-null variant or geometry) or a
  recorder error becomes `outcome unrecorded` with its reason; the run goes on.
- **Rows order.** Kept when the analyzed plan is sorted by Spark's `isSemanticallySorted` rule, else sorted by the
  stored text of each row.
- **The generator reads `declared.tsv` and `corpus-forms.tsv`, never Rust.** Their default directory is
  `crates/repark-testkit/tests/fixtures/families`, found from the module's own path (`--fixtures` names another).
  A cell id states its set, seed and draw: `g1.s1.d42`; a corpus form's id is `c1.f<row>`.

## Pointers

- Up: [../map.md](../map.md)
- Tests: [../../../tests/recorder/map.md](../../../tests/recorder/map.md)
