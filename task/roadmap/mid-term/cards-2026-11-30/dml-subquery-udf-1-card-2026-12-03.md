# Card DML-SUBQUERY-UDF-1: DELETE and UPDATE with a subquery or a Python UDF in WHERE refuse where Spark answers

**Date:** 2026-12-03. **Filed and part 1 built by:** `claude-opus-5-5` (xhigh), on the owner's word below.

**Rating:** S2, the owner's "first unit after the label".

**Status:** part 1 (subqueries, the Spark door) built on `fix/dml-subquery-where-1`, cut from main `70383dc60`. Part 2
(registered Python UDFs and pandas UDFs) is not built: it is a separate design. The merge waits for the owner's word.

The owner's words, verbatim (2026-12-03, about 19:02Z, to the orchestrator's item 3, "lift the Spark-door pause for
the first after-label unit: DELETE/UPDATE with a subquery or a Python UDF … Opus 5.5 xhigh builder, Opus 5.5 high
verifier, merge on your word"):

> Yes to 2 and 3, go ahead

## The hazard

Behind the G3-E8 refusal, DataFusion 54.1.0 plans a `DELETE`/`UPDATE` as a `Dml` node over a `Filter`; the optimizer
turns `IN`/`EXISTS` into a semi or anti join and a scalar subquery into a join, and the physical planner's
`extract_dml_filters` hands the Iceberg provider only `Filter` conjuncts on the target and the target scan's pushed
filters. A join carries none, so `IN`/`NOT IN`/`EXISTS`/`NOT EXISTS` reach the provider with no filter (every row), a
scalar comparison under `AND` with only the plain conjuncts, and a subquery over the target itself with the
subquery's own filters (wrong rows). Before the stopgaps (G3-E8, #54; rulings 106/135/139) these statements emptied
tables. The step 0 note (`SP/dmlsubq/grid/step0.md`, section 2) has the line numbers; nothing in RePark rebuilds the
predicate, so the refusal stays wherever the identity executor does not answer.

## Part 1, built

On the Spark door a `DELETE`, or an `UPDATE … SET <col> = <expression without a subquery>`, whose `WHERE` holds a
subquery now runs through the identity executor (`predicate_dml::execute_predicate_dml`): a `(_file, _pos)` scan of
the target pinned, the `WHERE` re-planned as a `SELECT` over it. `subquery_where::try_allowed_subquery_where` is the
widened allow-list (scalar comparisons with one or zero rows, `[NOT] IN`, `[NOT] EXISTS`, correlated or not, under
`AND`/`OR`/`NOT`/`CASE`, two subqueries, the target itself, another table, a temp view, `VALUES`, non-simple bodies);
`spark_ast::try_execute_identity_dml` routes it after the Spark-door AST rewrites (`ORDER BY` takes Spark's null
order) and after `subquery_where::spark_decorrelates`. No second executor; the ANSI router and `repark.sql()` are
unchanged. Kept on the G3-E8 refusal: `ANY`/`ALL` (Spark refuses them, `PARSE_SYNTAX_ERROR`); a full-name target
column inside a subquery over the target; the correlations Spark plans only with a domain join over the target, which
it refuses on copy-on-write with "Unexpected row-level read relations" (measured on 37 shapes, both write modes); a
`WHERE` over a struct, list, map or uuid column (the fork shapes). A shape the route declines meets the G3-E8 guard
in `apply_pregate_rewrites_after_identity_dml`, never the DML planner. `SCALAR_SUBQUERY_TOO_MANY_ROWS` still refuses.

**Counts** (head `8573d1db7`, release-fast, against main's package; [counts.json](../../../wo/dml-subquery-udf-1/evidence/counts.json)):
the verifier's grid, 3,435 cells: EQUAL 1,662 → 2,490, 828 onto Spark, 0 off, 0 `SILENT`, 0 refusals turned into a
stored value; every Spark-door `DELETE`/`UPDATE … WHERE <subquery>` cell Spark answers is `EQUAL`; the 12 `MERGE`
cells, every UDF, `repark.sql()` and DataFrame cell unchanged. Two builder probe sets measured on Spark first (672
and 324 cells, both write modes): 550 onto Spark, 0 off. #1458's insert corpora (2,116 cells): 0 moved. Product: 247
added lines. Pins: `crates/repark-spark/src/tests/dml_subquery_identity.rs`, the allow-list and decorrelation pins in
`predicate_dml/tests/subquery_where.rs`, and `python/repark/tests/writes/test_dml_subquery_identity_1.py` (424 Spark
cells, both ANSI modes, four layouts); five mutants, each killed
([mutants.json](../../../wo/dml-subquery-udf-1/evidence/mutants.json)). Re-pinned after main was merged in (CI run
47227357386 had it red): `crates/repark-sql/tests/cross_door.rs::cross_door_g3e8_refusals_render_identically`, six
subquery `DELETE`/`UPDATE`s over fresh tables, step 0 cells S0-13 to S0-18 (Spark 4.1.2, both ANSI modes, format v2,
copy-on-write). The ANSI door still refuses each with the G3-E8 text; the Spark door leaves Spark's rows (`orders`
emptied by the `IN`, scalar `=` and backticked-target `DELETE`s, kept by the `id > 1 AND IN` `DELETE` and the `NOT IN`
`UPDATE`) and refuses only `= ANY` (Spark: `PARSE_SYNTAX_ERROR`), with the ANSI door's text byte for byte. Three
mutants turn it red: the ANSI door's `DELETE` refusal dropped, the Spark door declining subquery DML, and the Spark
door's G3-E8 copy drifting from the ANSI door's.

**The other grids and the cost** (same product, finished 2026-12-03): #1477's grid (4,856 cells) 0 off, identical
cell by cell to #1477's head run; the struct-field (4,398 cells), signed-zero (4,584) and NTZ `DELETE` grids 0 off;
the Spark-door scoreboard (16,645 cells) 0 on, 0 off. The empty-scalar-subquery `UPDATE`/`DELETE` in
`test_scalar_subquery_empty_null_1.py` is re-pinned to Spark's rows, both ANSI modes. Cost on 1,000,000 rows,
median ms of six alternating runs per side under one exclusive hold, head against main: the literal-`IN` twins and
the one-row `DELETE` (C3) stay inside the 1.15x bar (C3 on copy-on-write is the closest, 1.12x); the subquery
shapes, which main refuses or already routes, run 1.08-1.19x their literal twins on the head, under 2x.

| shape | copy-on-write head / main ms | ratio | merge-on-read head / main ms | ratio |
|---|---|---|---|---|
| C1-lit | 371 / 369 | 1.00x | 204 / 208 | 0.98x |
| C2-lit | 368 / 367 | 1.00x | 227 / 218 | 1.04x |
| C3 | 262 / 234 | 1.12x | 140 / 137 | 1.02x |
| C1-sub | 442 / 433 | 1.02x; 1.19x its literal twin | 220 / 205 | 1.08x; 1.08x its literal twin |
| C2-sub | 398 / 385 | 1.03x; 1.08x its literal twin | 263 / 263 | 1.00x; 1.16x its literal twin |
| C1-and | 441 / refused | 1.19x its literal twin | 224 / refused | 1.09x its literal twin |
| C2-and | 401 / refused | 1.09x its literal twin | 253 / refused | 1.12x its literal twin |

## Part 2, not built

Registered Python UDFs and pandas UDFs in a `DELETE`/`UPDATE`/`MERGE` refuse before the engine (`sql_run.py` sends
the statement to `_sql_with_registered_udfs`, which rewrites only a `SELECT`); a pandas UDF cannot be registered at
all. A separate design: the step 0 note, section 3.

## Card lines (unchanged by part 1; they must not move)

- `repark.sql()`: no identity path, so every subquery `DELETE`/`UPDATE` keeps the G3-E8 refusal; it cannot plan a
  correlated reference through the `DELETE` alias ("No field named t.k"); it cannot run `MERGE`, though the G3-E8
  text recommends `MERGE`.
- `UPDATE … SET c = (SELECT …)` refuses ("UPDATE with SET column = (SELECT ...) is not supported"); `SET c = CASE
  WHEN [NOT] EXISTS/IN (…)` fails in planning on an internal name; a `SET` subquery with a `WHERE` subquery keeps G3-E8.
- The pandas UDF (`UNRESOLVED_ROUTINE` where Spark answers, `SELECT` too).
- The `SELECT` multi-column `IN` subquery (`(i, k) IN (SELECT …)`) refuses ("Too many columns"); its `DELETE` and
  `UPDATE` refuse the same way on the identity path.
- A correlation Spark plans only with a domain join (a non-equality correlation under an aggregate, `DISTINCT` or
  `LIMIT`, `[NOT] EXISTS` over an ungrouped aggregate, any correlation under a set operation) keeps G3-E8 in both
  write modes; Spark refuses it on copy-on-write and answers it on merge-on-read.
- A `VALUES` subquery mixing `DECIMAL` and `DOUBLE` refuses with DECIMAL-DOUBLE-UNION-COERCION-1 on the identity path
  (the Spark door's `VALUES` cell markers do not reach the re-planned `SELECT`); Spark answers.
- `docs/design/v3-statement-coverage.md` still shows `update-not-in-subquery-mor` and `update-exists-subquery-mor`
  as DIVERGES; their goldens now read EQUAL (a records follow-up).
- For the owner, unrated: `MERGE … WHEN MATCHED AND <scalar subquery>` (and a correlated `EXISTS` on merge-on-read)
  changes rows where Spark refuses (`UNSUPPORTED_MERGE_CONDITION.SUBQUERY`), 12 cells on main; first recorded on
  SCALAR-SUBQUERY-EMPTY-NULL-1 (item 5); no workload case reaches it.
- For the owner, unrated, found by this unit's probes and present on main: a whole-`WHERE` `[NOT] EXISTS` whose body
  is an ungrouped aggregate correlated to the target (`DELETE … WHERE EXISTS (SELECT max(s.i) FROM s WHERE s.k =
  t.k)`) takes the old `DELETE` allow-list (`try_allowed_delete_in`) and deletes only the correlated rows where Spark
  deletes every row (merge-on-read) or refuses (copy-on-write); the `SELECT` twin answers the same wrong rows. Part 1
  does not route it (its `UPDATE` and its nested forms keep G3-E8); `spark_decorrelates` applied to the old routes
  would refuse it.
