# Card DML-STRUCT-FIELD-1: DELETE and UPDATE over a struct field or map value refused with "No field named `__datafusion_extracted_<n>`"

**Date:** 2026-12-03. **Filed and built by:** `claude-opus-5-5`, on the owner's "Go with recommendations" and the
owner's proxy's answers of the same night.

**Status:** built on `fix/dml-struct-field-1`, cut from #1477's head `0a3ff0347` (DML-COMMON-EXPR-1). It absorbs
STRUCT-MAP-SUBSCRIPT-DML-1 (closed 2026-12-03 with a pointer here). Merge terms (the proxy's Q2): a fresh Opus 5.5
high verifier's PASS and green CI; one delta on a FAIL, a second FAIL parks.

**Rating:** S2, not label-blocking.

The owner's words, verbatim (2026-12-03, about 02:15Z): "Go with recommendations." The recommendation it accepts:
build the struct-field fix, limited to the 504 `__datafusion_extracted_1` refusals (a decline beside
`KeepDmlExpressions`), with the usual builder and a fresh check; the separate Arrow struct-assignment error stays a
card line. The same words seat the proxy (a Fable session answering in the owner's stead until 11:00Z).

The proxy's words, verbatim (2026-12-03, about 02:19Z, Q1, in part):

> ADOPT. New card DML-STRUCT-FIELD-1, S2, not label-blocking; it absorbs STRUCT-MAP-SUBSCRIPT-DML-1 (close that
> one with a pointer). The Arrow struct-assignment defect (the 160 cells today plus the 336 after the fix) is a card
> line on it, not built in this unit. Why: it is a loud refusal where Spark answers, on common shapes (st.a IS NULL,
> BETWEEN, IN, m['k']) across every type and layout, so S3 undersells it; it is outside the scalar label and no
> workload case has a struct, map or array column, so it does not block the label.

## Divergence

An Iceberg `DELETE … WHERE p` or `UPDATE … SET <column> = … WHERE p` refused with `Schema error: No field named
__datafusion_extracted_1` where Spark answers, when `p` reads a struct field, a nested struct or a map value and its
top is not a binary operator: `BETWEEN`, `NOT BETWEEN`, `IN`, `IS NULL`, `IS NOT NULL` on `st.a`; a `CASE` or `IF`
that returns a boolean; `st.b IS NULL`; `m['k'] > …`; `m['zz'] IS NULL`. Every field type (`INT`, `BIGINT`,
`DOUBLE`, `DECIMAL(10,2)`, `STRING`, `DATE`, `TIMESTAMP`), layout, format and write mode alike. On #1477's head the
grid written before the build (4,398 cells, 2,199 per ANSI mode) holds 504 such cells (252 per mode: 126 `DELETE`,
126 `UPDATE … SET s`). `SELECT` and every `MERGE` answer; a binary operator at the top (`st.a > 2`, `st.b.c > 1`,
`arr[0] > 1`) takes RePark's identity path and answers. STRUCT-MAP-SUBSCRIPT-DML-1's 20 cells
(`mp['k'] <op> named_struct(…)` on `DELETE` and `UPDATE`) are the same defect.

## Cause

DataFusion 54.1.0's `extract_leaf_expressions` (and its second pass, `push_down_leaf_projections`) ran under the
`Dml` node through the fall-through arm of `crates/repark-core/src/session/df_guards.rs::unnest_safe_optimizer_rules`:
it puts `Projection: get_field(st, 'a') AS __datafusion_extracted_1, …` under the DML's `Filter` and rewrites the
predicate to name the alias. The physical planner's `extract_dml_filters` and `extract_update_assignments` then hand
the Iceberg provider an expression over a column the table does not have. #1477's `KeepDmlExpressions` declined only
`common_sub_expression_eliminate`, which runs just before it.

## Fix

`KeepDmlExpressions` now also wraps `extract_leaf_expressions` and the `push_down_leaf_projections` wrapper
(`UnnestSafeLeafProjectionPushdown`), each under its own name and slot: a root `Dml` plan whose op is `DELETE` or
`UPDATE` keeps its expressions as written; `SELECT`, `MERGE`, `INSERT` and CTAS keep both rules, and
`enable_leaf_expression_pushdown` stays on (`tests/df_guard.rs::bare_session_keeps_leaf_expression_pushdown_enabled`).
Product: 4 lines added, 2 changed (band: up to 100).

## Measured on the branch

Spark 4.1.2 with Iceberg 1.11.0 (local hadoop catalog, session zone UTC). The branch's package `pkg-cand-0f84e856`
(built from `0f84e8569`, crates tree `e573f3dae`) against #1477's head package `pkg-head-f9a044bd` (crates tree
`ac274079f`), both release-fast.

- **The grid (4,398 cells).** 0 moved off Spark; 504 moved onto Spark (252 per mode). The 504: 252 `DELETE`, 252
  `UPDATE … SET s`; by family `between`, `notbetween`, `in`, `isnull`, `case`, `if`, `map` 56 each and
  `case_noelse`, `isnotnull`, `map_missing`, `nested_bnull` 28 each; every field type and all eight layouts
  (unpartitioned or identity-partitioned, copy-on-write or merge-on-read, v2 or v3). Per mode the branch holds
  1,865 / 1,894 `EQUAL` (ANSI on / off), 264 / 266 refused where Spark answers, 36 / 7 accepted where Spark refused
  (all on the head already), 34 / 32 both refused, 0 `SILENT`. 0 new `WROTE` or `PARTIAL-WRITE` flags; 0 refusals that
  became a stored value. The 1,998 `SELECT`, `MERGE` and DataFrame `filter`/`mergeInto` cells did not change.
- **The 336 nested-assignment cells** (`UPDATE … SET st.a = … WHERE p` 216, `SET st = named_struct(…) WHERE p` 120,
  `p` a provider-path predicate, scalar twins included): refusal to refusal, now the Arrow struct-assignment error
  (`arguments need to have the same data type` 184, `column types must match schema types` 152); 335 refused where
  Spark answers and 1 both refused, as on the head.
- **STRUCT-MAP-SUBSCRIPT-DML-1's 20 cells** (`mp['k'] <op> named_struct('b', 4, 'a', 3)` on `DELETE` and
  `UPDATE … WHERE`, ANSI on): Spark's rows on all 20 (measured live on Spark 4.1.2, matching the corpus); main and
  #1477's head refuse all 20, table unchanged.
- **Other grids:** #1477's grid (4,856 cells) class for class the head's, 0 moved; the NTZ `DELETE` grid (1,804
  cells) 0 cells differ; the signed-zero grid (4,584 cells) 0 cells differ; #1458's insert corpora (2,116 cells) 0 moved; the Spark-door scoreboard (16,645
  comparable cells, 51 lanes) 0 off, 0 on, 0 changed, 0 flaky.
- **The facade:** 50,705 cases, the 4 allow-listed failures only.
- **Cost** (1,000,000 rows, v2, six alternating runs per side under one exclusive hold, medians): the scalar twins
  `DELETE`/`UPDATE … WHERE v BETWEEN 10 AND 19` and the one-row `DELETE … WHERE k = 7` at 0.958 to 1.028 of the base
  (bar 1.15); the struct shapes, refused on the base, run at 0.983 to 1.040 of their scalar twins (0.21 s to 0.37 s).
- **After main `5b176b787` merged in** (head `06d704136`, a fresh verifier on Opus 5.5 high, PASS, 2026-12-03): the
  same results against main `5b176b787`; the facade 50,954 cases (main's newer tests), the 4 allow-listed failures
  only; cost 0.961 to 1.080 of main on the scalar twins and the one-row `DELETE`, the struct shapes 1.001 to 1.049
  of their twins.

## Card lines

- **The Arrow struct-assignment error** (not built here; the proxy's Q1): `UPDATE … SET st = named_struct(…) WHERE p`
  and `UPDATE … SET st.a = … WHERE p` on a provider-path `p`, and both with no `WHERE`, refuse with `Arrow error:
  Invalid argument error: arguments need to have the same data type` (copy-on-write) or `column types must match
  schema types` (merge-on-read) where Spark answers: 160 cells on #1477's head, and the 336 nested-assignment cells
  that refused with the extracted alias now refuse with it too (below).
- **`F.expr` filter on a field:** `df.filter(F.expr("st.a …"))` refuses `No field named st.a` (36 cells on the grid,
  head and branch alike); the same `F.expr` inside `mergeInto` answers.
- **`sign()`:** `sign(x)` is not registered on the SQL door: `UNRESOLVED_ROUTINE` on `SELECT`, `DELETE`, `UPDATE`
  and `MERGE`, scalar, field or nested-field argument, both ANSI modes, both write modes; Spark answers (`signum`'s
  alias). Measured 2026-12-03: 60 cells, the same on #1477's head and the branch.
- **A field of an array element in `MERGE`:** `MERGE … WHEN MATCHED AND ar[0].x > 0 …` refuses `This feature is not
  implemented: Dot access not supported for non-string expr`; Spark answers. `SELECT`, `DELETE` and `UPDATE` with the
  same predicate answer as Spark. Measured 2026-12-03: 24 refusing cells (`ar[0].x > 0`, `BETWEEN`, `IS NULL`; matched
  update and delete; both modes), the same on #1477's head and the branch.
- **For the owner, unrated:** `DELETE … WHERE st = named_struct(…)` deletes the matching row where Spark refuses
  (`IllegalArgumentException: Cannot create expression literal`), 14 grid cells (7 types, both ANSI modes),
  `ACCEPTED-WHERE-SPARK-REFUSED` with `WROTE`, on #1477's head already. This unit does not touch it and does not add to
  it.

## Pins

- `python/repark/tests/writes/test_dml_struct_field_1.py` (44 tests, 436 assertions, each measured on Spark 4.1.2, both
  ANSI modes): the eleven refusing families on `DELETE` and `UPDATE`, copy-on-write and merge-on-read, format v2 and
  v3; the scalar twins on `v`; `SELECT`, `MERGE … THEN UPDATE` and `MERGE … THEN DELETE` controls.
- `crates/repark-core/src/session/tests/df_guard.rs`: `delete_and_update_plans_keep_their_struct_field_reads` (red
  without the decline) and `select_and_insert_plans_keep_struct_field_extraction` (red when extraction is dropped for
  every plan).
- `crates/repark-spark/tests/struct_compare_by_position.rs`: the 20 STRUCT-MAP-SUBSCRIPT-DML-1 cells leave `KNOWN`;
  the test's own rule ("now matches; drop") requires it.

Evidence: [task/wo/dml-struct-field-1/evidence/](../../../wo/dml-struct-field-1/evidence/) (`counts.json`,
`mutants.json`).

**Close:** merged, or declined by a recorded ruling.
