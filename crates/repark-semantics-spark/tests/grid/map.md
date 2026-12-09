# repark-semantics-spark tests/grid: the grids, their harnesses and fixtures

Up: [../../map.md](../../map.md). The rules these grids measure are in the crate map.

| File | Holds |
|---|---|
| `tests/grid/composed.rs`, `tests/fixtures/composed.*` | the composed set: 4,189 cells (unit A3a), binding against `every_function`; its pair world also reads the views `r` (`a`, `c` over `p`) and `s` (`c`, `d` over `q`); `REPARK_REWRITE_DIFFERENCES=1` rewrites `composed.differences.tsv`, `REPARK_COMPOSED_FRESH=<prefix>` compares a set recorded outside. `PARAMETERS_COMPARED` holds 49 conditions (the 13 of ERR1, the 11 of ERR2, the 20 of ERR3 and the 5 of ERR4), which compare parameters (`differing_parameters`, field `parameters`); the aggregated and sorted grids use it through `judge_all`; the subqueried grid uses it through `judge_all` too. Others compare by name. `composed.rs` passes `spark.sql.groupByOrdinal` and `spark.sql.groupByAliases` from provenance. Tests: `the_statement_lookup_holds_a_function_of_every_placed_family` (the kit's `placement.tsv`); `a_function_of_no_scalar_kind_is_refused_by_its_name`. the typing and composed harnesses tolerate no `TRY` message of the validator (no `TRY_LOWER_BOUND`); every bound plan of the typing, composed and sorted grids passes the validator. `engine_refusal` is shared with `dml.rs`. |
| `tests/grid/sorted.rs`, `tests/fixtures/sorted.*` | the sorted set beside the composed set, on the same lookup; `REPARK_SORTED_FRESH` names a fresh set. `sorted.rs` exports `raw_end`, reads a grouped query's sort keys through `aggregated::engine_lines`, and its rule-citation test excuses nothing. |
| `tests/grid/aggregated.rs`, `tests/fixtures/aggregated.*` | the aggregated set (unit A3c), judged through `judge_all`; `REPARK_AGGREGATED_FRESH=<prefix>` compares a set recorded outside; `aggregated.rs` exports `is_distinct`, `render`, `headed`, `call_parts`, `calls` and `Seen` (`Seen::with_targets` prints a cast's target; the aggregated set keeps `Seen::new`); the rule-citation test excuses only `a3c.s1.checks581`'s unprinted WHERE condition (`unprinted_where`), not every refusal by name. |
| `tests/grid/joined.rs`, `tests/fixtures/joined.*` | the joined set (unit A3d): 1,674 cells, 1,619 of unit A3d (seed 1: 141 type pairs, 1,200 drawn, 28 join kinds over views that are never null, 94 world cells, 156 tableless corpus statements whose first stop was a join) and 55 added by its fix 1 (30 `c.s9.*` checks, 4 WHERE controls `a3df1.s1.clauses0..3`, 21 corpus statements `a3df1.k0..k20`); judged through `judge_all` plus a binding comparison of projected items, sort and group keys, filters, aggregate calls and each join with its condition, all in full (`written`, not `normal`); each cast prints its target `(Cast X TYPE)` on both sides; `REPARK_JOINED_FRESH=<prefix>` compares a set recorded outside; `REPARK_REWRITE_DIFFERENCES=1` rewrites `joined.differences.tsv`; `every_join_rule_cites_a_joined_cell_that_agrees` excuses no cell (the `refused_by_name` filter is gone); `a_join_condition_that_differs_per_row_is_refused_and_a_filter_over_the_join_is_not` asserts no stored row and `INVALID_NON_DETERMINISTIC_EXPRESSIONS` for each cited cell; `joined.rs` exports `walk` (unit A3e). |
| `tests/grid/windowed.rs`, `tests/fixtures/windowed.*` | the windowed set (unit A3e): 1,920 cells, `twice` (18: one function under two windows, ANSI on and off) and `checked` (102: the A3e check's cells); output columns, then the top projection's items with each window call inline as `(window <function> (partition ...) (order ...)* (frame rows|range <lower> <upper>))`, sort keys, filters and aggregates, compared only when either side holds a window; corpus views carry their table inline as `VALUES ... AS name(columns)`; `windowed.differences.tsv` holds 136 rows; `REPARK_WINDOWED_FRESH=<prefix>` compares a set recorded outside; the cited-cell test also reads `SPARK_WINDOWS.takes_order.cells`. |
| `tests/grid/subqueried.rs`, `tests/fixtures/subqueried.*` | the subqueried set (unit A4a): 3,080 cells, 115 cells joined in the third finish: the check's struct pairs whose field names differ in case (12) and one step away (arrays, maps, nested structs, other names: 36), the grouped IN, scalar and EXISTS values `regroup` checks (26), inline values (8), HAVING outer aliases (8), the three outer-name cases Spark reports unresolved (20) and seed 3's five new kinds (5), and 4 world views; the harness prints no item for a plan level whose top is a grouping aggregate (Spark's recorder prints the aggregate calls only), prints `(distinct)` for a distinct `UNION`, and reads a top projection of an `IN` subquery as Spark's conversion projection only when it casts a column of the plan under it at the same position. |
| `tests/grid/dml.rs` | builds each cell's world from the names in its statement as the grid's Spark run made it, and pins the 337 cells by count: an inner, ambiguous or top-level name that binds, or a Spark refusal the engine gives, is answered in full; every other cell stops at an outer reference. |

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
projection items by output-name class. `REPARK_ANALYZER_CORPUS_STOP` (the stop to keep: `|` separates several, each compared ignoring case) and `REPARK_ANALYZER_CORPUS_PLANS` (a file for the plan of each statement bound in full) are read by the same test. The corpus records no catalog, so a statement that reads a table stops
at the table's description; its count is the in-reach upper bound, not a bound count. It binds against `every_function` (the dialect's declarations and the seven `repark-fn-*` crates), not the test kit's suite.

**Unit A2, 2026-12-07: types.** Measured by the recorder's `typing` kind (analysis alone, both ANSI settings
per tuple, one stored answer when they agree): `tests/fixtures/typing.{ops1,ops2,more,extra}`. A citation is
`cell:tuple` (`op.add:4,5` is `c4 + c5` over the 47-column population `p`; `edge.020.ansi` a `rows` cell).
The population and the reason for each instance, the grids and their counts: the PR body and step 0's
design. A tuple whose Spark type RePark cannot hold (`IndeterminateStringType`) is stored `unheld`.

**The typing grid.** `tests/grid/typing.rs` walks every tuple of every cell through the analyzer in both modes and fails on an answer that differs; `REPARK_NOT_SUPPORTED_YET` is counted apart and never as equal.

**Fix round of A2, 2026-12-08** (`typing.fix`: `lit`, `set`, `tdef`, `case`, `names`, `char`, `mapkey`,
`fail` cells). All grids: 216,186 cell-modes, 66,617 equal, 109,904 refused equal, 39,637 not yet, 28 known,
0 off (these counts do not cover `typing.fix2`; see Fix 2 of A2 at the end); every not-yet and known class has its exact count in `tests/grid/typing/excuses.rs`, and a function the
test declares (`coalesce`, `array`, `map`, `greatest`, `IF`) is counted not yet, never equal.

The harness's `COLLATE NULL` excuse excuses only the `dataType` parameter (every other parameter is compared, and Spark's text must hold `COLLATE NULL` and the engine's must not).

**Fix 2 of A2.** `typing.fix2` holds 18 executed edges, `fail.163`-`fail.165` and `fail.167`-`fail.181` (both modes), the max-date edges `fail.118max` and `fail.119max` (both modes), 8 `over.*` edges (ANSI), 28 typing cells of the second review (`va.*`, `vd.*`, `vf.*`, `vg.*`, `vh.*`, `vk.*`, `vl.*`) and 3 `vw.` cells (a nested `CASE`; a string reference only in `ELSE`). The known differences live in `tests/grid/typing/differences.rs` (each with its reason, kind, the one field it excuses and its cells) and are counted in `tests/grid/typing/excuses.rs`; the over-declared failures of S3-3 are `OVER_DECLARED` in `tests/grid/typing/differences.rs`.
