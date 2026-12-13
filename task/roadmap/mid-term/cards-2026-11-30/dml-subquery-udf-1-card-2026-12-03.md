# Card DML-SUBQUERY-UDF-1: DELETE and UPDATE with a subquery or a Python UDF in WHERE refuse where Spark answers

**Date:** 2026-12-03. **Filed and part 1 built by:** `claude-opus-5-5` (xhigh), on the owner's word below.

**Rating:** S2, the owner's "first unit after the label".

**Status:** CLOSED UNMERGED on 2026-12-13 (PR #1484, by the orchestrator on the owner's word "You decide on the PRs"). Its branch `fix/dml-subquery-where-1` is kept with part 1's build and evidence. Today these statements are refused, which is safe; the own engine's DML stage takes this card. The record below is as the PR left it; a second fresh verification had failed the delta-2 head on 2026-12-06.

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
tables. The step 0 note of the build (scratch, not in the repository) had the line numbers; nothing in RePark rebuilds the
predicate, so the refusal stays wherever the identity executor does not answer.

## Part 1, built

On the Spark door a `DELETE`, or an `UPDATE … SET <col> = <expression without a subquery>`, whose `WHERE` holds a
subquery now runs through the identity executor (`predicate_dml::execute_predicate_dml`): a `(_file, _pos)` scan of
the target pinned, the `WHERE` re-planned as a `SELECT` over it. `subquery_where::try_allowed_subquery_where` is the
widened allow-list (scalar comparisons with one or zero rows, `[NOT] IN`, `[NOT] EXISTS`, correlated or not, under
`AND`/`OR`/`NOT`/`CASE`, two subqueries, the target itself, another table, a temp view, `VALUES`, non-simple bodies);
`spark_ast::try_execute_identity_dml` routes it after the Spark-door AST rewrites (`ORDER BY` takes Spark's null
order) and after `subquery_where::identity_matches_spark` (named `spark_decorrelates` before delta 2). No second executor; the ANSI router and `repark.sql()` are
unchanged. Kept on the G3-E8 refusal: `ANY`/`ALL` (Spark refuses them, `PARSE_SYNTAX_ERROR`); on the new route only, a
full-name target column inside a subquery over the target (main's old `DELETE` allow-list still answers that shape,
for example `DELETE … WHERE EXISTS (SELECT 1 FROM t b WHERE b.k = ice.ns.t.k)`, equal to Spark); the four delta-2
shapes below; the correlations Spark plans only with a domain join over the target, which
it refuses on copy-on-write with "Unexpected row-level read relations" (measured on 37 shapes, both write modes); a
`WHERE` over a struct, list, map or uuid column (the fork shapes). A shape the route declines meets the G3-E8 guard
in `apply_pregate_rewrites_after_identity_dml`, never the DML planner. `SCALAR_SUBQUERY_TOO_MANY_ROWS` still refuses.

**Counts** (head `8573d1db7`, release-fast, against main's package; `task/wo/dml-subquery-udf-1/evidence/counts.json` on branch `fix/dml-subquery-where-1`):
the verifier's grid, 3,435 cells: EQUAL 1,662 → 2,490, 828 onto Spark, 0 off, 0 `SILENT`, 0 refusals turned into a
stored value. Corrected by delta 2: the fresh verification of `38ce3525c` found shapes this route answered unlike
Spark (A1 to A4 below), so "0 refusals turned into a stored value" and "every Spark-door subquery `DELETE`/`UPDATE`
cell Spark answers is `EQUAL`" did not hold for the head; that grid and the other grids below were lost in a reboot
and are not re-verified; the 12 `MERGE`
cells, every UDF, `repark.sql()` and DataFrame cell unchanged. Two builder probe sets measured on Spark first (672
and 324 cells, both write modes): 550 onto Spark, 0 off. #1458's insert corpora (2,116 cells): 0 moved. Product: 247
added lines. Pins: `crates/repark-spark/src/tests/dml_subquery_identity.rs`, the allow-list and decorrelation pins in
`predicate_dml/tests/subquery_where.rs`, and `python/repark/tests/writes/test_dml_subquery_identity_1.py` (424 Spark
cells, both ANSI modes, four layouts); five mutants, each killed
(`task/wo/dml-subquery-udf-1/evidence/mutants.json` on branch `fix/dml-subquery-where-1`). Re-pinned after main was merged in (CI run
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

## Delta 2 (2026-12-06): the four shapes the fresh verification caught, declined

A fresh verification of `38ce3525c` failed the PR on four shapes this route newly answered unlike Spark 4.1.2 (main
refuses each with G3-E8). Each is now declined by the identity route's allow-list, so it meets the G3-E8 refusal with
the table untouched; nothing new is taught to the engine.

- **A1, data loss.** DataFusion plans an `IN` subquery that is not a whole conjunct as a mark join whose mark is
  two-valued. Spark's nested positive `IN` is two-valued too, but its nested `NOT IN` is null-aware, so a `NOT IN`
  under `OR`, `CASE`, `coalesce`, `if`, `nvl` or `<=>` (and `NOT (x IN …) OR …`) deleted or updated rows Spark keeps
  when the subquery returns a `NULL` or the outer key is `NULL`. Now kept on G3-E8: a `NOT IN`, or `NOT (x IN …)`,
  that is not a whole conjunct of its `WHERE`/`HAVING`, and a positive `IN` with anything but `AND`/`OR` above it,
  at every level of the plan (`identity_matches_spark`, `seated`). `EXISTS`, `NOT EXISTS` and scalar comparisons
  matched Spark at every measured position and stay routed.
- **A2.** `x [NOT] IN (SELECT '<string>')` with nothing else in the body: Spark's parser reads a typed literal and
  refuses (`UNSUPPORTED_TYPED_LITERAL`). Kept on G3-E8, nested bodies included; `AS c`, `FROM`, `WHERE`, `LIMIT`,
  `UNION`, `= (SELECT 'b')`, `EXISTS (SELECT 'b')` and `IN (SELECT 2)` stay routed (Spark answers each).
- **A3.** Any volatile expression in the re-planned `SELECT` (`rand`, `randn`, `random`, `uuid`, `shuffle`, `ORDER BY
  rand()`, in a subquery or beside it): Spark refuses `INVALID_NON_DETERMINISTIC_EXPRESSIONS`. One test of the
  planned expressions' volatility; `current_date()`, `current_timestamp()` and `now()` are stable and stay routed.
  `monotonically_increasing_id`, `spark_partition_id` and `input_file_name` already refused (`UNRESOLVED_ROUTINE`).
- **A4.** A full-name target column (`ice.ns.t.k`) once the target has an alias: Spark refuses `UNRESOLVED_COLUMN`.
  Kept on G3-E8 on the new route; main's old `DELETE` allow-list still answers its own bare `[NOT] EXISTS`/`IN`
  form (a card line below). `ns.t.k` and `t.k` after an alias were already refused.

**Delta-2 counts** (head `dcb7800e7`, release-fast, against main's package and the failed head's;
`task/wo/dml-subquery-udf-1/evidence/counts.json` on branch `fix/dml-subquery-where-1` `delta2_positions`). Step 0 measured the positions
on Spark 4.1.2 first: {`IN`, `NOT IN`, `EXISTS`, `NOT EXISTS`, a scalar `>=`} x {whole conjunct, under `OR`, under
`NOT`, a `CASE WHEN` condition, `coalesce`, `IS NULL`, `= false`, `<=> false`, `if`, `nvl`, `AND` inside `OR`} x {no
`NULL`, a `NULL` in the subquery, a `NULL` outer key, empty} x {correlated, not}, `DELETE` in both write modes with
`UPDATE` and ANSI-off samples, plus 52 A2/A3/A4/nested statements: 1,076 cells. This head: 652 `EQUAL`, 366 refused
where Spark answers (table untouched), 54 refused by both, 4 answered where Spark refuses (main's own routes, as on
main); 0 rows unlike Spark and 0 refused cells with a changed table. Against main, 652 cells move from refused to
`EQUAL` and no other cell changes class. Against the failed head, its 132 cells unlike Spark (wrong rows or writes
Spark refuses) are refused with the table untouched. The verifier's reproducer (8 statements, both write modes, both
ANSI modes): 32 of 32 refused with the G3-E8 text, table untouched. Pins:
`typed_literal_in_lists_and_aliased_full_target_names_stay_off_the_allow_list` and `a_null_seated_in_or_a_volatile_plan_declines_the_identity_route` beside the
allow-list; the facade's A2/A3/A4 refusals and `test_declined_in_seats_keep_the_g3e8_refusal` (A1 and the re-pinned
`case_in`), 20 cells red on the failed head's package. Four mutants, one rule removed each, each killed (patches in
`task/wo/dml-subquery-udf-1/evidence/mutants.json` on branch `fix/dml-subquery-where-1`). Product: 297 added lines against main (+50).

**Card lines this delta gives back** (the failed head answered these as Spark; they now keep G3-E8, 252 cells): a
positive `IN` under `CASE`, `coalesce`, `if`, `nvl`, `IS NULL`, `<=> false` or `= false` (132; Spark's nested `IN`
is two-valued like DataFusion's mark, so these matched, but a negation above them can turn either engine's optimizer
toward the null-aware anti join, as `NOT (x IN …) OR …` showed); a `NOT IN` under `NOT`, `IS NULL` or `= false`
(60, equal only because both optimizers rewrite them alike); a `NOT IN` under `OR`, `CASE`, `coalesce`, `if`, `nvl`,
`<=> false` or `AND` inside `OR` when neither the subquery nor the key holds a `NULL` (56); a positive `IN` as a `CASE`
result and a `NOT IN` under `OR` inside a subquery body whose data hid the difference (4).

## Second verifier FAIL (2026-12-06): three more families, F1 to F3. Not merged; with the owner

A second fresh verifier (`claude-opus-5-5`, effort xhigh) checked the delta-2 head `df163326b`. A1 to A4 are closed:
its re-run of the first verifier's reproducer (32 cells) and of all 456 of that verifier's cells found 0 cells off
Spark, and all 13 mutants are killed, the facade shows the allow-listed failures only, and cost is inside the bar.
Its own 250-cell attack found three families this PR newly routes that still change a table Spark leaves. Main
refuses each with the G3-E8 text. The orchestrator ran the verifier's reproducer again: 14 of 14 cells reproduce.

- **F1 (inside the label).** A2's rule declines one spelling of a wider parse difference. Spark reads `SELECT` inside
  `IN ( ... )` as an expression whenever it can, and refuses: `k IN (SELECT +1)`, `k IN (SELECT -1)`,
  `k IN (SELECT (1))`, `s IN (SELECT ('a'))`, `s IN (SELECT 'a' || 'b')` and their `NOT IN` and `UPDATE` forms. The
  head deletes or updates the matching rows.
- **F2 (format v3, outside the label).** `identity_matches_spark` answers "matches" when its `SELECT` twin does not
  plan. A `WHERE` that names a row-lineage column (`_row_id`, `_last_updated_sequence_number`) fails the twin and
  plans on the scratch table, so the A1 and A3 rules are skipped: an `UPDATE` with `NOT IN` under `OR`, or with
  `rand()` in the subquery, changes rows where Spark refuses.
- **F3 (inside the label, data loss).** A subquery that reads another table under an alias equal to the target's
  bare name, with the target's column named in full:
  `DELETE FROM ice.ns.t WHERE id > 0 AND EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)` deletes every
  row where Spark deletes three. The full name is rewritten to the alias `t`, which the subquery's own relation
  then captures. The `UPDATE` and scalar-subquery forms change rows likewise.

The bare `EXISTS` form of F3 empties the table on main as well, through the allow-list that predates this PR. That
is carded apart as DML-SUBQUERY-ALIAS-SHADOW-1 (on main's cards, awaiting the owner's rating).

Under the review cap (build, verify, one delta, re-verify) a second FAIL goes to the owner. No further delta is
built until the owner rules. Other lines the second verdict adds, all unchanged from main: a v3
`UPDATE ... WHERE _row_id >= 0` with no subquery answers where Spark refuses; `DELETE FROM t WHERE rand() >= 0 AND
id = 1` answers where Spark refuses; an upper-case target alias, `first`/`last`/`any_value`/`min_by`/`max_by`/
`mode`/`listagg` in a subquery, a correlated scalar subquery without an aggregate, and `~(-2)` are refused where
Spark answers.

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
  does not route it (its `UPDATE` and its nested forms keep G3-E8); `identity_matches_spark` applied to the old routes
  would refuse it.

## Card lines found by the delta-2 verification (2026-12-06; unchanged here, present on main)

- An upper-case column in a subquery source binds to the target: with `ice.ns.uc(K, X)`, `DELETE FROM t WHERE EXISTS
  (SELECT 1 FROM ice.ns.uc WHERE K = 2)` deletes only the target's `k = 2` rows where Spark (case-insensitive) deletes
  every row; main's old allow-list routes it. The same resolution refuses some newly routed shapes Spark answers.
- An aliased target named by its full name on main's routes (`DELETE FROM ice.ns.t AS a WHERE ice.ns.t.k = 2`, and its
  bare `EXISTS`/`IN` subquery twins) answers where Spark refuses `UNRESOLVED_COLUMN`; delta 2 declines it on the new
  route only.
- `DELETE … WHERE id IN (SELECT x FROM s WHERE rand() >= 0)`, the bare form main's old allow-list takes, answers where
  Spark refuses `INVALID_NON_DETERMINISTIC_EXPRESSIONS`; delta 2's volatility test runs on the new route only.
- The `SELECT` twin of A1 (`SELECT … WHERE k NOT IN (SELECT …) OR …`) returns the mark join's rows on main too.
- Refusals where Spark answers, the safe direction, unchanged from main: `SELECT col1 FROM VALUES …`, `x DIV 2`, a
  correlated `IN (… ORDER BY … LIMIT 1)`, a correlated top-level `NOT IN` (DataFusion's null-aware anti join takes
  one key), an outer-only correlated scalar subquery, multi-column `IN`, `UPDATE … SET c = (SELECT …)`, a `WHERE`
  over a list, map or struct, and an ANSI-off `' 2'` string key under `IN`.
