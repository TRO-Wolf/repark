# repark-semantics-spark tests/grid: the grids, their harnesses and fixtures

Up: [../../map.md](../../map.md).

| File | Holds |
|---|---|
| `tests/grid/composed.rs`, `tests/grid/joined.rs`, `tests/grid/windowed.rs`, `tests/grid/generated.rs`, `tests/grid/subqueried.rs`, `tests/grid/correlated.rs` | the six stored sets (composed, joined, windowed, generated, subqueried, correlated) and their `tests/fixtures/<set>.*` files: [tests/fixtures/map.md](../fixtures/map.md) |
| `tests/grid/sorted.rs`, `tests/fixtures/sorted.*` | the sorted set beside the composed set, on the same lookup; `REPARK_SORTED_FRESH` names a fresh set. `sorted.rs` exports `raw_end`, reads a grouped query's sort keys through `aggregated::engine_lines`, and its rule-citation test excuses nothing. |
| `tests/grid/aggregated.rs`, `tests/fixtures/aggregated.*` | the aggregated set (unit A3c), judged through `judge_all`; `REPARK_AGGREGATED_FRESH=<prefix>` compares a set recorded outside; `aggregated.rs` exports `is_distinct`, `render`, `headed`, `call_parts`, `calls` and `Seen` (`Seen::with_targets` prints a cast's target; answers whose casts print a target use it, older ones keep `Seen::new`); the rule-citation test excuses only `a3c.s1.checks581`'s unprinted WHERE condition (`unprinted_where`), not every refusal by name. The binding render prints the four higher-order functions as Spark's classes (`arraytransform`, `arrayfilter`, `arrayexists`, `arrayforall`), a lambda as `lambdafunction` over its body and one `namedlambdavariable` per parameter, a variable as `namedlambdavariable`. Grouping sets: `aggregated/map.md`. |
| `tests/grid/dml.rs` | builds each cell's world from the names in its statement as the grid's Spark run made it, and pins the 337 cells by count: an inner, ambiguous or top-level name that binds, or a Spark refusal the engine gives, is answered in full; each cell's outer references, as the table and column each reads, are compared with Spark's (`grid337.outer.tsv`); a cell Spark refuses must refuse with Spark's condition; the cells left stop at a named refusal (`not yet: an outer reference`, 4 cells: 9301 and 9302, a subquery that starts with WITH, where Spark reads the target; 9317 and 9318, two levels out, where Spark says `UNRESOLVED_COLUMN.WITH_SUGGESTION`). Counts: 302 compared by column, 31 Spark refusals equal, 4 stopped. |
| `tests/fixtures/grid337.outer.tsv` | for each of the 337 row-change cells, Spark 4.1.2's answer (`answered` or `refused <condition>`) and the outer references of its analyzed plan (`EXPLAIN EXTENDED` on Iceberg, a hadoop catalog), each written `catalog.namespace.table.column`, sorted, without repeats, `-` for none; the target table is created per cell with the grid's columns, the side tables by their family, and a bare `t_N` that is not a CTE is a temporary view over `ice.ns.sv`, as `spark_world` builds it. |
| `tests/grid/units.rs` | the unit forms' cells (`gr1.s1.unitforms`): every refusal by condition and every parameter, every answer by name, full type, nullability and its bound tree in the recorder's form (the unit is not a child, as in Spark); questions 20, 21, 28 and 29 compare columns only (card GR1-C4 and plans with a filter, sort or aggregate); question 5 skips the alias name (card GR1-C2). |
| `tests/grid/lambdas.rs` | lambda cells by rows: binds each statement of `fixtures/lambdas.rows.tsv` over `ice.ns.h` and compares Spark's names, types with every nullability and rows (an evaluator of Scan, Values, Project, Filter and Sort, with the higher-order functions below), or the fallback construct, or Spark's condition and parameters. The evaluator folds (`aggregate`, `reduce`), zips with NULL padding, walks map entries (`map_filter`, `transform_values`, `transform_keys`; a NULL or duplicate key fails), merges two maps (`map_zip_with`), sorts by a comparator, and casts between the value kinds it holds (card LAM1-C6 closed); five tests by family (G, Z, M, S rows; refusals and run-time failures) and one test of each lambda parameter's type and nullability over the bound plan. |

**Binding grid, unit A1, 2026-12-07.** The grid is `tests/fixtures/binding.requests.txt` and
`binding.answers.txt`: 3,140 cells of Spark 4.1.2 with Iceberg 1.11.0, recorded by the recorder's `binding`
kind (analysis alone: each projected item and filter with every column as its ordinal in the one relation
read, and each extraction as a step). `b.*` (2,890): a table `ice.ns.t` with columns named like the table,
an alias, the namespace and the catalog, read ten ways (no alias; aliased `q`, `a`, `k`, `st`, `t`; a
temporary view `t` with and without an alias; an alias list; `USE ice.ns` then `t`), 132 spellings in the
`SELECT` list and 25 in `WHERE`, under both `spark.sql.caseSensitive` settings. `n.*` (210): output names of
105 written items. `g.*` (16): the SELECT forms of the 337-cell grid's eight top-level cells. `x.*` (24):
lateral aliases, literal functions, metadata columns, extraction refusals, filters, a duplicate alias name.

**Measured results.** Grid (`b`, `x`): 2,914 cells, 855 bound equal, 2,051 refused with Spark's condition, 8
reported not supported yet (a lateral alias, a literal function, a metadata column, a non-boolean filter, each
under both settings), 0 off. Output names (`n`): 79 equal (73 named, 6 refused with Spark's condition), 131
reported for a later unit. The 337 cells bind in the world Spark's grid made (the tables of `ice.ns2`, a temporary view for an unqualified name, and the struct, map and struct-named columns of the side tables), with the full function lookup: 177 answered as Spark answers (bound in full, or refused with Spark's condition), 160 stopped at an outer reference, refused as not supported yet, none bound differently.

**The corpus** (`tests/grid/corpus.rs`, ignored; `REPARK_ANALYZER_CORPUS` names a file of the P0 corpus's
70,201 accepted query texts, one per line, escaped): counted by what stops each, and its single-relation
projection items by output-name class. `REPARK_ANALYZER_CORPUS_STOP` (the stop to keep: `|` separates several, each compared ignoring case), `REPARK_ANALYZER_CORPUS_PLANS` (a file for the plan of each statement bound in full) and `REPARK_ANALYZER_CORPUS_STANDINS` (a file of stand-in tables) are read by the same test. The corpus records no catalog, so a statement that reads a table stops
at the table's description; its count is the in-reach upper bound, not a bound count. With `REPARK_ANALYZER_CORPUS_STANDINS` set, each line of that file (a 0-based line number of the corpus file, then the escaped `CREATE TABLE`, `CREATE VIEW` or `CREATE TABLE ... AS SELECT` texts that the statement's own test sent for the tables it reads, tab-separated, each before any text that reads it) gives that statement its own catalog: each text is parsed by the engine's parser and placed in the test kit's `MemoryCatalog` as a table (a view and a `CREATE TABLE ... AS SELECT` take the output columns of their query, bound against the stand-ins placed before it; an Iceberg table whose `format-version` property is 3 gets the v3 metadata columns). A text that does not parse, names a type the catalog cannot hold, or whose query does not bind is counted and skipped. The test then also prints the stand-in texts by fate, the stops of the statements that carry stand-ins, and twenty examples per stop with the statement's line number. A stand-in schema is a guess from the test's own text, so these counts are estimates. Without the variable the output is unchanged. The stand-in file is built outside the repository. It binds against `every_function` (the dialect's declarations and the seven `repark-fn-*` crates), not the test kit's suite.

**Unit A2, 2026-12-07: types.** Measured by the recorder's `typing` kind (analysis alone, both ANSI settings
per tuple, one stored answer when they agree): `tests/fixtures/typing.{ops1,ops2,more,extra}`. A citation is
`cell:tuple` (`op.add:4,5` is `c4 + c5` over the 47-column population `p`; `edge.020.ansi` a `rows` cell).
The population and the reason for each instance, the grids and their counts: the PR body and step 0's
design. A tuple whose Spark type RePark cannot hold (`IndeterminateStringType`) is stored `unheld`.

**The typing grid.** `tests/grid/typing.rs` walks every tuple of every cell through the analyzer in both modes and fails on an answer that differs; `REPARK_NOT_SUPPORTED_YET` is counted apart and never as equal. `every_spelling_row_agrees_with_its_cells` also reads the test kit's family sets `b2` and `b4`, where the new spelling rows' cells are.

**Fix round of A2, 2026-12-08** (`typing.fix`: `lit`, `set`, `tdef`, `case`, `names`, `char`, `mapkey`,
`fail` cells). All grids: 216,186 cell-modes, 66,617 equal, 109,904 refused equal, 39,637 not yet, 28 known,
0 off (these counts do not cover `typing.fix2`; see Fix 2 of A2 at the end); every not-yet and known class has its exact count in `tests/grid/typing/excuses.rs`, and a function the
test declares (`coalesce`, `array`, `map`, `greatest`, `IF`) is counted not yet, never equal.

The harness's `COLLATE NULL` excuse excuses only the `dataType` parameter (every other parameter is compared, and Spark's text must hold `COLLATE NULL` and the engine's must not).

**Fix 2 of A2.** `typing.fix2` holds 18 executed edges, `fail.163`-`fail.165` and `fail.167`-`fail.181` (both modes), the max-date edges `fail.118max` and `fail.119max` (both modes), 8 `over.*` edges (ANSI), 28 typing cells of the second review (`va.*`, `vd.*`, `vf.*`, `vg.*`, `vh.*`, `vk.*`, `vl.*`) and 3 `vw.` cells (a nested `CASE`; a string reference only in `ELSE`). The known differences live in `tests/grid/typing/differences.rs` (each with its reason, kind, the one field it excuses and its cells) and are counted in `tests/grid/typing/excuses.rs`; the over-declared failures of S3-3 are `OVER_DECLARED` in `tests/grid/typing/differences.rs`.
