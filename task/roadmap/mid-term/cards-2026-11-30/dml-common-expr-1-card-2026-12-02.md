# Card DML-COMMON-EXPR-1: DELETE and UPDATE refused with "No field named `__common_expr_<n>`"

**Date:** 2026-12-02. **Filed and built by:** `claude-opus-5-5`, on the owner's Q5 ruling of 2026-12-01.

**Status:** built on `fix/dml-common-expr-1`; the fresh verifier (2026-12-02, Opus 5.5 high) passed it with 0 class (a)
findings. The owner gave the merge word on 2026-12-02: "merge 1476, 1475 and 1477; treat the 19 like the 35".

**Rating:** S2, not label-blocking. The owner's words, verbatim (2026-12-01, about 20:40Z, Q5, in part):

> The __common_expr refusals get a card: S2, not label-blocking. A small unit
> fixes them after the blockers have seats. Fable measured 12 predicate shapes;
> two refuse (a CASE that returns a boolean, and a function call under BETWEEN).
> If the fix merges before v1.5.8 is cut, the label does not name it. Otherwise
> the label names the refusal.

On zero pruning, the same answer: "RePark follows the predicate's meaning, on reads and writes." `DELETE` and
`UPDATE` with a zero predicate over a single-signed-zero file change nothing on Spark; that is a kept divergence.

## Divergence

An Iceberg `DELETE … WHERE p`, `UPDATE … SET … WHERE p` or `UPDATE … SET s = CASE WHEN p THEN … END` refused with
`Schema error: No field named __common_expr_<n>` where Spark answers, when `p` repeats a sub-expression after
simplification: a `CASE`, `IF`, `coalesce` or `nvl` that returns a boolean, `BETWEEN` or `NOT BETWEEN` over a
function or arithmetic, `i NOT BETWEEN k - 1 AND k - 1`, and the signed-zero seats' `IN` and `BETWEEN` forms. On
`UPDATE … SET … CASE` the repeated `OR` shapes (`year(ts) = 2020 OR year(ts) = 2021` and its kin) refused too. The
verifier's grid, written before the build (4,856 cells): 522 refusing cells per ANSI mode on main `e016bbb79`, every layout
and format alike; no `SELECT` and no `MERGE` refused.

## Cause

DataFusion 54.1.0's `common_sub_expression_eliminate`, kept from the recommended rule list by the fall-through arm
of `crates/repark-core/src/session/df_guards.rs::unnest_safe_optimizer_rules`, puts `Projection: <expr> AS
__common_expr_<n>` under the DML's `Filter` (or under the `UPDATE` projection) and rewrites the predicate to name
the alias. The repetition comes from `simplify_expressions` (`CASE WHEN p THEN true END` becomes `p IS NOT DISTINCT
FROM true OR p IS DISTINCT FROM true AND NULL`; `f(x) BETWEEN a AND b` becomes `f(x) >= a AND f(x) <= b`) and from
the signed-zero seats (`CAST(v AS DOUBLE)`, `__repark_normalize_zero__(v)`). The physical planner's
`extract_dml_filters` and `extract_update_assignments` then hand the Iceberg provider an expression over a column the
table does not have. A `WHERE` whose top is a binary operator, `NOT` or parentheses takes RePark's identity path (a
re-planned `SELECT`) and never reached the provider, which is why `year_or` answered on `DELETE` and `UPDATE`.

## Fix

`KeepDmlExpressions` in `df_guards.rs` wraps `common_sub_expression_eliminate` under its own name and slot and
declines a `Dml` plan whose op is `DELETE` or `UPDATE`; every other plan (`SELECT`, `MERGE`, `INSERT`, CTAS) keeps
the elimination. Product: 32 lines added, 1 changed (band: up to 100).

## Measured on the head

Spark 4.1.2 with Iceberg 1.11.0 (local hadoop catalog, session zone UTC), head `9e2e04a82` (package
`pkg-head-9e2e04a8`) against main `e016bbb79` (package `pkg-main-50739c60`, the same product tree), both
release-fast. The PR head `f9a044bd7` has the same product: its crates tree (`ac274079`) differs from the package's
(`c3b10eb3`) only in `tests/df_guard.rs` and `tests/map.md`. The verifier measured `pkg-head-f9a044bd`, built from the
head.

- **The grid (4,856 cells).** 0 moved off Spark; 958 moved onto Spark (479 per mode). The 522 refusing cells per
  mode: 479 `EQUAL`, 35 `ACCEPTED-WHERE-SPARK-REFUSED`, 8 `SILENT` (`ZERO-PRUNE`); none refuses. No other cell
  changed class. Per mode, by verb: `DELETE` 121 onto Spark, 35 to `ACCEPTED-WHERE-SPARK-REFUSED`, 4 to `SILENT`;
  `UPDATE` 156 onto, 4 to `SILENT`; `UPDATE … SET … CASE` 202 onto. By family: `betweenfn` 155 onto and 31 to
  `ACCEPTED-WHERE-SPARK-REFUSED`, `boolret` 162 onto, `fable12` 74 onto and 4, `notbetween` 24 onto, `signedzero`
  64 onto and 8 to `SILENT`. Every layout moved alike (`u-`, `p-`, `d-`, `v3-`, both write modes). The 2,472
  `SELECT` and `MERGE` cells (SQL, DataFrame, Column) are unchanged. Head per mode: 2,230 `EQUAL`, 30 `SILENT`,
  22 `REFUSED-WHERE-SPARK-ANSWERS`, 44 `ACCEPTED-WHERE-SPARK-REFUSED`, 102 `BOTH-REFUSED` (main: 1,751, 22, 509,
  9, 137). Both ANSI modes alike.
- **The signed-zero grid (4,584 cells):** 0 moved off Spark against its recorded main (`9fee03371`); 560 onto (448
  `SILENT` to `EQUAL` from fixes merged since that main, 112 of the 128 `__common_expr` refusals to `EQUAL`). The other
  16 (8 per mode, `v IN (-0.0D)` over `FLOAT` on `part_v` and its swapped form on `part_p`, `DELETE` and `UPDATE`)
  now follow the predicate's meaning where Spark prunes the `+0.0` partition by bits: the same `ZERO-PRUNE` class as
  the grid's 8, the kept divergence of the owner's Q5.
- **The NTZ DELETE grid (1,804 cells):** 0 moved off Spark against its recorded main; 884 onto (the #1472 counts); the
  40 spring-forward gap cells stay as #1472 left them.
- **#1458's insert corpora (2,116 cells):** 0 moved against main's package.
- **The facade:** 50,661 cases; the 4 allow-listed failures and one more, `test_cast_overflow_insert_1.py`'s
  `upd/div0-col` (`UPDATE … SET v = (id - id) / (id - id)`), whose recorded RePark answer was this refusal. The head
  answers as Spark 4.1.2 (`CAST_OVERFLOW_IN_TABLE_INSERT`, SQLSTATE 22003, with ANSI on; `NULL` stored with ANSI off),
  so the cell's RePark override is removed and it asserts Spark's answer.
- **The Spark-door scoreboard (16,645 comparable cells):** main and the head both 9,238 `EQUAL`; 0 moved on, 0 off,
  0 flaky.
- **Cost** (1,000,000 rows, six alternating runs per side under one exclusive hold, medians, head over main): `DELETE`
  `year_or` 1.015 copy-on-write and 1.027 merge-on-read; `UPDATE` `year_or` 0.991 and 1.007; one-row `DELETE … i = 7`
  1.100 and 1.046 (the identity path, untouched by this change). Main refuses the `CASE` shapes; the head answers them in
  0.333 s and 0.197 s (`DELETE`), 0.346 s and 0.217 s (`UPDATE`), and the one-row `CASE` `DELETE` in 0.193 s and
  0.073 s. Worst ratio 1.100 against the 1.15 bar.

## The 43 cells per mode, and the same Spark defect beyond the grid

The build answers with the predicate's meaning on all 43, as the brief asked; each was a refusal on main and is now
a change Spark does not make. In the grid, no other cell turned a refusal into a stored value.

| Group | Cells per mode | Main | Head | Spark |
|---|---|---|---|---|
| Copy-on-write `DELETE`, `BETWEEN`/`NOT BETWEEN` over a function or arithmetic: `between_fn`, `bt_date_trunc` (`u-cow`, `p-cow`, `d-cow`, `v3-cow`); `nbt_date_trunc`, `bt_lower`, `nbt_lower`, `bt_abs`, `nbt_abs`, `nbt_year`, `bt_arith`, `nbt_arith`, `bt_fn_colb` (`u-cow`, `p-cow`, `d-cow`) | 35 | refuses (`__common_expr`) | deletes the predicate's rows: the rows Spark keeps on the merge-on-read twin, all 70 cells | refuses: `ValidationException: Cannot find field '_common_expr_1'`, or `INTERNAL_ERROR_ATTRIBUTE_NOT_FOUND` (`bt_fn_colb`) |
| `ZERO-PRUNE`: `v IN (-0.0D)` over `FLOAT` (`zf_in_neg`), `DELETE` and `UPDATE` on `u-cow`, `u-mor`, `p-cow`, `p-mor` | 8 | refuses (`__common_expr`) | deletes or updates rows 1 and 2 (`-0.0` and `0.0`), the meaning | prunes the `-0.0`-only file and changes nothing |

Classes on the head: the first group `ACCEPTED-WHERE-SPARK-REFUSED`, the second `SILENT`. Main already deletes by the
meaning on 9 cells of the first family (`bt_year`, `bt_cast`, `nbt_cast` copy-on-write `DELETE`). The second group is
the kind the owner's Q5 ruled a kept divergence ("RePark follows the predicate's meaning, on reads and writes").

**The first group under the owner's rule C1.** The owner did not answer within two hours, so the recommendation
stands (2026-12-02 20:24Z): the head answers with the predicate's meaning, and the group is a card line as a
Spark defect. The group is a class, not the shape names: a copy-on-write `DELETE` whose predicate holds `BETWEEN` or
`NOT BETWEEN` over a function or arithmetic, which Spark 4.1.2 refuses with Iceberg's `_common_expr` defect.

**The same defect beyond the grid.** The fresh verifier found it on 8 unseen cells and 11 attack cells per mode (19
per mode, 38 cells), outside the grid's 43: `BETWEEN`/`NOT BETWEEN` over `upper`, `length`, `round`, `month`,
`substr`, `hour`, a `CAST` to `STRING` and `abs` of arithmetic; inside `coalesce`; and under `NOT CASE`, on v2 and
v3 copy-on-write layouts. On each, Spark refuses, main refused with `__common_expr`, and the head deletes exactly the
predicate's rows, the rows Spark deletes on the merge-on-read twin. The owner ruled them into the first group's class
(2026-12-02, "treat the 19 like the 35"): the head answers with the predicate's meaning, and they share its card line
as a Spark defect.

## Card lines outside the unit (left as main's)

- `writeTo(t).overwrite(cond)` refuses where Spark answers (22 per mode): `plain`, the `OR` of `AND` terms, `bt_plain`,
  `nbt_plain` ("Cannot delete file where some, but not all, rows match filter"), `cast_range`
  (`INVALID_NON_DETERMINISTIC_EXPRESSIONS`), and the zero-literal `IN` lists ("Cannot convert Spark predicate").
- Spark 4.1.2 with Iceberg 1.11.0 refuses a copy-on-write `DELETE` whose predicate is `BETWEEN`/`NOT BETWEEN` over a
  function or arithmetic: a Spark/Iceberg defect, the first group above.
- `CAST(ts AS DATE) NOT BETWEEN …` merge-on-read `DELETE` on `p-mor`/`d-mor` (2 per mode): Spark also deletes the
  row whose `ts` is NULL; main and the head follow the meaning (`SILENT`).
- The boolean `nvl2` (measured beside the grid, ANSI on, table `X`, both write modes): `nvl2(k, k > 2, false)` and
  `nvl2(s, CASE WHEN i = 1 THEN true END, false)` refuse with a `type_coercion` error on every statement, `SELECT`
  and `MERGE` included, on main and on the head; Spark answers. Not a `__common_expr` refusal. In the same probe
  `ifnull(k > 2, false)` refused on main and answers as Spark on the head (`DELETE`, `UPDATE`, `UPDATE … SET`), and
  `nullif(k > 2, false)` copy-on-write `DELETE` is refused by Spark and deleted by the meaning on main and the head.
- NOT-BETWEEN-DML-CSE-1: its string forms answered on main already; its `INT` twin (`nb_int`) is one of this unit's
  cells and answers on the head on every layout, format v3 included.
- `zd_in_neg` (`v IN (-0.0D)` over `DOUBLE`): `SELECT`, `DELETE`, `UPDATE` and `df_select` stay `SILENT` on main and
  the head (the kept divergence); `df_overwrite` still refuses.
- Without the elimination, an `UPDATE … SET s = CASE WHEN <p> …` whose `p` repeats a sub-expression evaluates it at
  each occurrence; the cost below measures the shapes the README named.
- Found by the fresh verifier, head = main:
  - `DELETE`/`UPDATE … WHERE` with `rand()` or `uuid()`: Spark refuses `INVALID_NON_DETERMINISTIC_EXPRESSIONS`; main
    and the head answer with identical rows (54 cells).
  - A struct field in `DELETE`/`UPDATE` (`WHERE st.a BETWEEN 1 AND 3`, `WHERE CASE WHEN st.a > 1 THEN true END`)
    refuses with "No field named `__datafusion_extracted_1`": the sibling rule `extract_leaf_expressions` hands the
    provider an alias, the same mechanism as this unit. Spark answers. Outside the scalar label.
  - An aliased `DELETE FROM t AS a WHERE CASE WHEN abs(a.i) > 2 THEN true END` refuses `UNRESOLVED_COLUMN`; Spark
    answers.
  - A subquery in a `DELETE`/`UPDATE` `WHERE` (90 cells) and a registered Python UDF (54 cells) are refused before
    planning; Spark answers.
  - `abs(i) BETWEEN 1 AND 3 AND abs(d) BETWEEN 1 AND 10`, copy-on-write `DELETE`: Spark refuses with the same
    `_common_expr` defect; main and the head delete the meaning.

## Pins

- **Python:** `python/repark/tests/writes/test_dml_common_expr_1.py`, 30 cases (both ANSI modes), every assertion
  measured on Spark 4.1.2 (ANSI on and off answer alike): the refused families (`CASE`/`IF`/`coalesce`/`nvl` returning
  a boolean, `BETWEEN`/`NOT BETWEEN` over a function or arithmetic, `i NOT BETWEEN k - 1 AND k - 1`, the signed-zero
  `IN` and `BETWEEN` forms) on `DELETE`, `UPDATE` and `UPDATE … SET … CASE`, copy-on-write and merge-on-read; the
  repeated `OR` shapes and the unpruned zero on `UPDATE … SET`; the controls that must not move (the repeated-expression
  shapes main answers on `DELETE` and `UPDATE`, `SELECT`, `MERGE … UPDATE`, `MERGE … DELETE`). Copy-on-write `DELETE`
  over `BETWEEN` with a function, and `v IN (-0.0D)` over `FLOAT` on `DELETE`/`UPDATE`/`SELECT`, are left unpinned:
  Spark refuses or prunes there (the 43 above). 16 of 30 red on main's package, 30 green on the head.
- **Rust:** `crates/repark-core/src/session/tests/df_guard.rs`: `delete_and_update_plans_name_no_common_expression_column`
  (`DELETE` and `UPDATE … WHERE` with a repeated `abs(i)` and a boolean `CASE`, `UPDATE … SET … CASE`) and
  `select_and_insert_plans_keep_common_expression_elimination` (`SELECT` filter and projection, `INSERT … SELECT`).
  `session::tests::df_guard` holds 15 tests; the filter `df_guard` also matches `df_guards::*` and runs 115, all green
  on the head.
- **Mutants** (`task/wo/dml-common-expr-1/evidence/mutants.json`): the fix dropped (DML-M1), the fix on `UPDATE …
  WHERE` only (DML-M2), the elimination dropped for every plan (DML-M3); each turns a Rust pin red, tree restored.

## The label

Item 12 of the draft label text (PR #1470, not edited here) names this refusal. If this unit merges before v1.5.8 is
cut, the owner's Q5 says the label does not name it. The head leaves no refusal: it answers the 43 per mode, and the
same Spark defect beyond the grid, with the predicate's meaning. If an item stays, it names the class: a copy-on-write
`DELETE` whose predicate holds `BETWEEN` or `NOT BETWEEN` over a function or arithmetic, which Spark refuses and
RePark answers with the predicate's rows.

Up: [map.md](map.md).
