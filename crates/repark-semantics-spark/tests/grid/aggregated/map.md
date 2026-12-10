# repark-semantics-spark tests/grid/aggregated: the grouping-set grid, its harness and fixtures

Up: [../map.md](../map.md).

| File | Holds |
|---|---|
| `tests/grid/aggregated.rs` (GS1) | unit GS1 adds `gs1.s1.groupingsets0`-`167` (42 forms over `p` and `q`, both ANSI settings), drawn by `statements --family groupingsets`; the engine side prints a grouping-set aggregate's keys as Spark's `Expand` columns (one `(group (col n+i))` per key after the n input columns, then the grouping id, then `_gen_grouping_pos` when two sets hold the same keys); a sort or filter above that aggregate renders a key as its `Expand` column. |
| `tests/grid/aggregated/sets.rs` | the grouping-set grid tests: Spark's `Expand` ids and nullability for 32 bound stored cells (`SPARK_EXPANDS`); the 64-key and 4096-set limits; the repeated empty set; the rules over columns (`CERTAIN_OR_FALLBACK`); one name for 18 expression-key forms (`a_grouping_set_with_any_key_that_is_not_a_column_falls_back_by_one_name`); the judge's set comparison; the case and spelling forms over corpus-style stand-ins (declared through `standin_world`, bound through `analyzed` with and without the statement text), each against Spark 4.1.2. |
| `tests/grid/aggregated/sets/rows.rs` | evaluates each bound grouping-set plan over five rows of `ice.ns.d` (`id, k, v` = (10,1,2), (20,2,1), (30,3,NULL), (40,1,3), (9,2,5)): scan, expand, group, `count`/`sum`/`max`, projection, `HAVING`, `ORDER BY` (nulls first or last), `LIMIT`, with `+ - *`, comparisons, `and or not`, `isnull isnotnull coalesce abs upper`, `CASE` and casts; it compares the rows with Spark 4.1.2's, else the fallback's name or the error condition; a plan it cannot evaluate is named. |
| `tests/fixtures/expands.tsv`, `tests/fixtures/sets.rows.tsv` | `expands.tsv`: the grouping ids of Spark 4.1.2's analyzed `Expand` for every stored cell whose Spark plan holds one (188 cells); the aggregated and sorted judges compare the engine's sets with it. `sets.rows.tsv`: cell, statement, Spark 4.1.2's rows over the five rows (sorted unless the statement has `ORDER BY`; equal with ANSI on and off in all 85), and the engine's answer: `rows` or a fallback name or a condition. |

**See also:** `tests/grid/corpus.rs`: `analyzed` takes the statement text as an argument (the corpus run passes none); `standin_world` and `World` are public to the grid.
