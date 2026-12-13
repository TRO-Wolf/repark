# repark-semantics-spark tests/grid: the grids, their harnesses and fixtures

Up: [../../map.md](../../map.md).

| File | Holds |
|---|---|
| `tests/grid/composed.rs`, `tests/grid/joined.rs`, `tests/grid/windowed.rs`, `tests/grid/generated.rs`, `tests/grid/subqueried.rs`, `tests/grid/correlated.rs` | the six stored sets and their `tests/fixtures/<set>.*` files: [tests/fixtures/map.md](../fixtures/map.md) Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/sorted.rs`, `tests/fixtures/sorted.*` | the sorted set beside the composed set, on the same lookup; `REPARK_SORTED_FRESH` names a fresh set. `sorted.rs` exports `raw_end`, reads a grouped query's sort keys through `aggregated::engine_lines`, and its rule-citation test excuses nothing. |
| `tests/grid/aggregated.rs`, `tests/fixtures/aggregated.*` | the aggregated set (unit A3c), judged through `judge_all`; grouping sets: `aggregated/map.md`; unit FWG1: `call_parts` prints `AggregateCall.order` by `WithinGroupRole`, `render` prints a collation-only string cast (`is_collation_cast`) as `(Collate <input> (ResolvedCollation))` Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/dml.rs` | the 337 cells: builds each cell's world from the names in its statement as the grid's Spark run made it, its target a table with a row identifier and the `Delete` and `Update` capabilities; since unit A6 each statement binds in full as a `Delete` or `Update` plan on that target Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/rc.rs` | the A6 row-change grid: binds each cell of `tests/fixtures/rc.rows.tsv` (`DELETE`, `UPDATE`, `MERGE`) in both ANSI modes and checks it as wanted, with eight named tests (outcome, plan facts, refusal parameters, row identifier, store casts) Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/fixtures/grid337.outer.tsv` | for each of the 337 row-change cells, Spark 4.1.2's answer and the outer references of its analyzed plan Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/units.rs` | the unit forms' cells (`gr1.s1.unitforms`): every refusal by condition and every parameter, every answer by name, full type, nullability and its bound tree in the recorder's form (the unit is not a child, as in Spark); questions 20, 21, 28 and 29 compare columns only (card GR1-C4 and plans with a filter, sort or aggregate); question 5 skips the alias name (card GR1-C2). |
| `tests/grid/lambdas.rs` | lambda cells by rows: binds each statement of `fixtures/lambdas.rows.tsv` over `ice.ns.h` Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/lambdas/lateral.rs` | LATERAL cells: table functions, subqueries, select-list, set-operation and outer-star cells, and outer references in the subquery's `FROM` (units LAT1 to LAT5) Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/lambdas/lateral/sets.rs` | the set-operation cases of the LATERAL dependent-join plan test (`set_cases`) and the plan shape they are compared with (`set_shape`): the operator, `ALL` or `DISTINCT`, each side's outer columns and the side that carries a cast (unit LAT4) |
| `tests/grid/lambdas/lateral/from.rs` | the LAT5 cases of a `LATERAL` subquery's `FROM` Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/lambdas/subqueries.rs` | the scalar, `EXISTS` and `IN` subquery cells by rows (`qry.`, [`tests/fixtures/subqueries.rows.tsv`](../fixtures/map.md)) Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/travelled.rs` | the time-travel set (unit TT1): time-travel cells over a 4-snapshot table with a tag, two branches and two schema changes, and the edge cells: the DATE and TIMESTAMP_NTZ range ends under three fixed zones, an all-digit version that is also a tag name, and a branch-only commit later than main's head; its fixtures: [tests/fixtures/map.md](../fixtures/map.md) |
| `tests/grid/metadata.rs` | the 109 measured metadata-column cells (`tests/fixtures/mc.rows.tsv`) Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/synonyms.rs` | the NAMES1 cells (`tests/fixtures/names.rows.tsv`, 570): Spark's names and types (566) or a fall-back by name (4); 11 tests, among them two spellings in one statement, `ceil` and `floor` with a scale, the one-argument `log` and the grammar forms |
| `tests/grid/support.rs` | `world`, `bind`, `rendered` and `is_not_yet`; a metadata read renders at its place in Spark's relation output: the data columns, then `_spec_id`, `_partition`, `_file`, `_pos`, `_deleted`, `_row_id`, `_last_updated_sequence_number` (Spark adds every metadata column of the table; the engine's scan reads only the referenced ones) |
| `tests/grid/measured.rs` | the FL1 grid: the 142 cells of `tests/fixtures/fl.rows.tsv`, each checked against its wanted outcome, and the argument casts of the bound family calls against Spark's analyzed text. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/gen2.rs` | the GEN2 grid: binds each cell of `tests/fixtures/gen2.rows.tsv` (the generators `stack`, `inline` and `inline_outer`) and the targeted tests of their rules. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/structs.rs` | the STR1 grid: binds, refuses or falls back each cell of `tests/fixtures/str.rows.tsv` as wanted, and the unit's named tests. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/sk1.rs` | the SK1 grid: checks each of the 150 cells of `tests/fixtures/sk1.rows.tsv` as wanted in both ANSI modes, and 12 tests of the sketch calls: casts, defaults, retyped `NULL`s, refusals and fall-backs by name. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/sk2.rs` | the SK2 grid: checks each of the 264 cells of `tests/fixtures/sk2.rows.tsv` as wanted in both ANSI modes, and 11 tests of the calls of the 25 SK2 functions. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/tn1.rs` | the TN1 grid: checks each of the 223 cells of `tests/fixtures/tn1.rows.tsv` as wanted in both ANSI modes, and 11 tests of the `to_number` and `try_to_number` calls. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/a5.rs` | the A5 precedence grid: checks each of the 461 cells of `tests/fixtures/a5.rows.tsv` in both ANSI modes against Spark's error or its fall-back by name, and the named tests of which error wins and of the proposal rule. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/ic1.rs` | the IC1 grid: checks each of the 226 cells of `tests/fixtures/ic1.rows.tsv` in both ANSI modes against Spark, and the named test that no cell binds where Spark refuses at analysis. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/names2.rs` | the NAMES2 grid over `tests/fixtures/names2.rows.tsv` in both ANSI modes and both TIME settings (1,912 checks); unit FWG1 fix 3: views `v_ct`/`v_ct0` hold Spark's stored column names, `time_calls_without_their_spelling_have_no_name` pins the unspelled-name fall-back Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/names2_time.rs` | the named tests of the TIME gate: cast sites, call gate, backstop, error order, inline tables, relations, `lag`/`lead` defaults, row changes. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/fwg1.rs` | the FWG1 grid over `tests/fixtures/fwg1.rows.tsv` (572 Spark 4.1.2 rows, both ANSI modes): `FILTER`/`WITHIN GROUP` outcomes, retained `filter`/`order`, refusal precedence, output names and collation derivation. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |
| `tests/grid/qual1.rs` | the QUAL1 grid over `tests/fixtures/qual1.rows.tsv` (509 Spark 4.1.2 + Iceberg 1.11.0 rows, both ANSI modes): four-or-more-part names at every length, aliases, stars, joins, hidden columns, `SELECT *` of 16 metadata tables (formats 2-3); checks outcomes, column origins, star expansions, short-name lookups. Rules: [CONTRACT.md](../../CONTRACT.md#per-file-rules). |

**Binding grid, unit A1, 2026-12-07.** The grid is `tests/fixtures/binding.requests.txt` and
`binding.answers.txt`: 3,140 cells of Spark 4.1.2 with Iceberg 1.11.0, recorded by the recorder's `binding`
kind (analysis alone: each projected item and filter with every column as its ordinal in the one relation
read, and each extraction as a step). `b.*` (2,890): a table `ice.ns.t` with columns named like the table,
an alias, the namespace and the catalog, read ten ways (no alias; aliased `q`, `a`, `k`, `st`, `t`; a
temporary view `t` with and without an alias; an alias list; `USE ice.ns` then `t`), 132 spellings in the
`SELECT` list and 25 in `WHERE`, under both `spark.sql.caseSensitive` settings. `n.*` (210): output names of
105 written items. `g.*` (16): the SELECT forms of the 337-cell grid's eight top-level cells. `x.*` (24):
lateral aliases, literal functions, metadata columns, extraction refusals, filters, a duplicate alias name.

**Measured results.** Grid (`b`, `x`): 2,914 cells, 857 bound equal, 2,051 refused with Spark's condition, 6
reported not supported yet (a lateral alias, a type conversion for a filter condition, the function current_date, each
under both settings), 0 off. Output names (`n`): 104 equal (98 named, 6 refused with Spark's condition), 106
reported for a later unit. The 337 cells bind in the world Spark's grid made (the tables of `ice.ns2`, a temporary view for an unqualified name, and the struct, map and struct-named columns of the side tables), with the full function lookup: 177 answered as Spark answers (bound in full, or refused with Spark's condition), 160 stopped at an outer reference, refused as not supported yet, none bound differently.

**The corpus** (`tests/grid/corpus.rs`, ignored; `REPARK_ANALYZER_CORPUS` names a file of the P0 corpus's
70,201 accepted query texts, one per line, escaped): counted by what stops each, and its single-relation
projection items by output-name class; every plan it binds is run through the plan validator, and an invalid plan stops of its own as `invalid plan: <the invariant's number and title>`, not as `bound in full`. `REPARK_ANALYZER_CORPUS_STOP` (the stop to keep: `|` separates several, each compared ignoring case), `REPARK_ANALYZER_CORPUS_PLANS` (a file for the plan of each statement bound in full; a plan the validator refuses is not written) and `REPARK_ANALYZER_CORPUS_STANDINS` (a file of stand-in tables) are read by the same test. The corpus records no catalog, so a statement that reads a table stops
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
