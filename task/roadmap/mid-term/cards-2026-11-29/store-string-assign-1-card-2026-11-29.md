# Card STORE-STRING-ASSIGN-1: a `VALUES` string is stored where Spark refuses

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's word of 2026-11-29, verbatim: "Whether this is already on a card: main stores `INSERT INTO t VALUES (9, '2024-06-15')` into a DATE column where Spark refuses with CANNOT_SAFELY_CAST. If it is not, card it and ask me the rating."

**Status:** delta 1 built 2026-12-01 (below); built 2026-11-30 with [VALUES-POSITION-CAST-1](values-position-cast-1-card-2026-11-29.md), seat A′ with G1 widened and the gate-first line dropped (the owner, 2026-11-30: "widen G1 and drop the gate-first line from this PR; fence 220"). Rated and filed 2026-11-29. The `DOUBLE`/`FLOAT` text gate is its own unit under this card (below).

**Rating:** S1, label-blocking (the owner, 2026-11-29). The owner's words, verbatim:

> STORE-STRING-ASSIGN-1 is S1 and label-blocking. It covers every column type and every insert shape where a VALUES string is stored and Spark refuses.

**Unit:** one unit with [VALUES-POSITION-CAST-1](values-position-cast-1-card-2026-11-29.md); step 0 picks the seat. It runs after the date PRs (#1448, #1449) and before [GSET-EMPTY-1](gset-empty-1-card-2026-11-29.md) (the owner, 2026-11-29).

## History

The id was named on 2026-09-29 as the v1.5.2 card owning "STRING into DATE/numeric through VALUES and writers stores where Spark refuses" ([release-diff-1-5-1-pre-existing.md](../release-diff-1-5-1-pre-existing.md) row PE-14, S2 there; the archived ledger row R-STN-10 in [2026-10-30-store-ts-to-numeric-1-ledger.md](../../../ledgers/archive/2026-10/2026-10-30-store-ts-to-numeric-1-ledger.md)). No card file and no map row were filed.

The INT slice (`VALUES (1, '42')` into an INT column) is a row of [STRING-CAST-SILENT-1](../string-cast-silent-1-card-2026-11-16.md), added 2026-11-23.

## Measured on main `862d7155a`

Measured 2026-11-29 on main `862d7155a` and Spark 4.1.2 with Iceberg 1.11.0, New York session, built `TIMESTAMP_LTZ`, an Iceberg table `(id INT, d DATE)`, each cell in a fresh table and read back, ANSI on and off alike:

| cell | Spark | main |
|---|---|---|
| `INSERT INTO t VALUES (9, '2024-06-15')` | refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`, nothing stored | stores `(9, 2024-06-15)` |
| `INSERT INTO t VALUES (9, '2024-06-15 12:34')` | refuses `CANNOT_SAFELY_CAST` | refuses (`simplify_expressions` failed), nothing stored |
| `INSERT INTO t VALUES (9, 'x')` | refuses `CANNOT_SAFELY_CAST` | refuses (`simplify_expressions` failed), nothing stored |
| `INSERT INTO t SELECT 9, '2024-06-15'` | refuses `CANNOT_SAFELY_CAST` | refuses (`repark_insert_store_assignment`), nothing stored |
| `INSERT INTO t VALUES (9, DATE'2024-06-15')` | stores | stores |

Only the `VALUES` door with a text that main's cast parses stores; the stored value is the text's date. The divergence is a store where Spark refuses.

## Measured 2026-11-29 on main `5f060597f`

Measured on main `5f060597f` (its product tree equals `3f5cab6b2`'s), Spark 4.1.2 with Iceberg 1.11.0, ANSI on, a New York session and a local Hadoop catalog. Each cell is a fresh table `(id INT, c <type>)` seeded with one row. `V` is `VALUES (9, <text>) AS v(id, c)`, and the 27 insert shapes are: `direct` (`INSERT INTO t VALUES (9, <text>)`), `star` (`SELECT * FROM V`), `cols`, `paren`, `where`, `order`, `limit`, `distinct`, `nested`, `nested_cols`, `union_vals`, `union_tab`, `cte_pre`, `cte_post`, `join`, `swap`, `three`, `expr`, `agg`, `collist`, `collist_rev`, `view`, `one_col`, `sel_lit`, `inline`, `ow_star` and `ow_direct`.

Spark refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` in every shape except `union_tab`. Main stores where Spark refuses in:

| type, text | shapes where main stores and Spark refuses | value main stores |
|---|---|---|
| `DATE`, `'2024-06-15'` | 17: `direct star cols paren where order limit distinct nested nested_cols union_vals cte_post join expr agg collist collist_rev` | `2024-06-15` |
| `INT`, `'42'` | 18: the same 17 and `swap` | `42` |
| `DECIMAL(10,2)`, `'1.555'` | 17: the same 17 as `DATE` | `1.56` |

Where Spark refuses, the other shapes refuse on main too, and `union_tab` stores on both. For `DATE` with `'2024-06-15 12:34'`, main refuses in all 27 shapes and Spark stores only `union_tab`. The RePark tables read back on Spark with the same rows main reported, in all 55 cells where main stored.

## Not measured

BOOLEAN, BIGINT, DOUBLE, TIMESTAMP, `TIMESTAMP_NTZ`, ANSI off on the 27 shapes, the DataFrame writers, `MERGE` and `UPDATE`.

## PR #1458 parked (2026-12-01)

The last delta (head `7cb38f586`: keys for NTZ-built sessions, `UNION` arms of different types, nested targets from scalar sources, and `INTERSECT`/`EXCEPT` holding a `VALUES`; three grids with NTZ sessions, 0 cells off Spark outside F6) failed its last-round re-check on 2026-12-01 with 3 class (a) findings, 58 cells. The owner's words of 10:20Z park it: "This is the last round: a silent wrong store at the re-check parks it." It stays as a draft.

- **F-A, a silent wrong store:** `INSERT INTO t SELECT k, array(x) FROM VALUES ('5', 9) AS v(x, k)` into `ARRAY<INT>` stores `[5]` on the head, where Spark refuses `CANNOT_SAFELY_CAST` and main refuses; also `[2.5]` into `ARRAY<DOUBLE>`, a date into `ARRAY<DATE>`, and through a join; all 8 sessions. The nested-target key declines only a scalar source, and the store-assignment check does not look inside a list. Main already stores `[5]` from `SELECT 9, array('5')`, with no `VALUES`.
- **F-B:** a `VALUES` reached through a CTE under `INTERSECT` or `EXCEPT` escapes the set-operation key; with ANSI on, Spark and main store and the head refuses (35 cells).
- **F-C:** a nested `UNION` whose first arm is a bare `NULL` hides the arms' type difference; with ANSI on, Spark and main store and the head refuses (15 cells).
- The owner named the 70 run-time `TIMESTAMP_NTZ` cells an exception (2026-12-01, 17:05Z). The re-check measured 68 more of the same class in its own attack, and 18 where Spark refuses `CAST(<number> AS TIMESTAMP)` in such a session and the head stores.
- **Card line (head = main, unlike Spark):** in a session built with `TIMESTAMP_NTZ`, `VALUES (9, NULL), (10, DATE '2024-06-15')` into a `TIMESTAMP_LTZ` column: main stores UTC midnight, Spark stores midnight in the session zone, and the head refuses with an internal error (6 cells).

STORE-STRING-ASSIGN-1 and VALUES-POSITION-CAST-1 stay open and label-blocking. Part 2 of this card waits with them.

## Related

DATE-STRING-PARSE-1 (#1449) keeps main's `VALUES` cast, so its head refuses `VALUES (9, '2024-06-15 12:34')` as main does.

## Built (2026-11-30)

Seat `crates/repark-spark/src/spark_ast.rs::execute_passthrough_inner` → `crates/repark-spark/src/insert_values_source.rs::plan_values_insert`:
a non-overwrite `INSERT INTO` whose source holds a `VALUES` is planned from the source alone, so each `VALUES` keeps
its own cell types as Spark's inline table does, and the conform projection and `Dml` are built as DataFusion's
`insert_to_plan` builds them. 220 added product lines (fence 220). The planner's target typing stays where:

- **G1:** a `VALUES` cell is not a constant (a literal, a typed literal, the door's `TIMESTAMP_NTZ` literal, a
  signed or parenthesised constant, a `CAST` of a constant, `NULL`), a multi-row `VALUES` column holds constants of
  two kinds (`NULL` aside), or the source does not plan alone;
- **G2:** a `VALUES` row holds `DEFAULT`;
- **G3:** the target or a conform expression does not resolve, or a text source column lands in a `DOUBLE`/`FLOAT`
  column (the insert store gate keeps main's place after `spark_float_stringify`);
- **G4:** a `UNION` puts a text column beside a non-text one.

Measured against main `9a01c613e` on Spark 4.1.2 with Iceberg 1.11.0, every RePark table read back on Spark:

| corpus | cells | moved onto Spark | moved off |
|---|---:|---:|---:|
| step 0's grid (12 types × 59 shapes, New York and UTC, ANSI on and off) | 9,086 | 1,622 | 0 |
| the new rows (text beside a function or `CAST`, multi-row, nested and zoned `VALUES`) | 6,576 | 220 | 0 |
| the insert corpora (seven attack scripts) | 2,116 | 0 | 0 |
| the Spark-door scoreboard, all lanes | 16,645 | 0 | 0 |

Evidence: [task/wo/store-string-assign-1/](../../../wo/store-string-assign-1/).

## What stays as main (card lines)

- **G1 on step 0's grid:** 0 cells (every grid cell is a constant).
- **G1 on the new rows:** 3,632 cells keep main's plan; 1,593 are unlike Spark, the same 1,593 main answers. Of
  those, 720 were Spark-equal on the first step 1's standalone plan, so a narrower G1 would put them on Spark: text
  functions into a non-text column (`concat` 118, `trim` 118: main stores where Spark refuses), `CAST(<expression>
  AS <type>)` 70, `coalesce(<typed>, NULL)` 68 and the `CASE`/`nvl`/`if`/`coalesce` cells of swapped shapes (main
  casts by position). Such a key needs the cell's DataFusion type (about 25 more product lines, beyond the fence).
  The rest (873) are unlike Spark on both plans: `nullif` beside a typed value 164 (Spark refuses
  `INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE`, main stores), a text row beside a typed row 184
  (Spark refuses `INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE`, main stores), `coalesce`/`if`/`CASE`/`nvl`
  cells 285, an expression row beside a literal row 79, nested rows 120 (most under a swapped or star shape), text
  functions in a `UNION ALL` arm 31 and zoned cells 10. Every cell is named in the evidence (`g1_residue.json`).
- **G1 in the facade:** 810 tests take main's plan for at least one statement; all pass but the 4 whose other
  statement is a pin edited below.
- **G4:** 124 grid cells (`union_arm`, `union_tab`), 39 unlike Spark, the same 39 as main.
- **`STRING` `CAST('abc' AS STRING)` in a `UNION ALL` arm** (2 new-row cells, both sessions): both refuse where Spark
  stores; the head's text is DataFusion's `Internal error: cannot convert text Utf8View`, main's
  `simplify_expressions` text.
- **Unchanged and outside this card:** `WITH … INSERT` (DataFusion "not implemented", 92 grid cells),
  `MERGE`/`UPDATE`/`DELETE` with a `VALUES` subquery (246), `DATE` from a `TIMESTAMP` in New York through `INSERT
  OVERWRITE`, `MERGE` and `BY NAME` (18, STORE-TIMESTAMP-UTC-1), CTAS of `NULL` (30, read-back text only).

## The `DOUBLE`/`FLOAT` text gate: its own unit under this card

The owner, 2026-11-30, verbatim: "The DOUBLE/FLOAT text gate is its own unit under STORE-STRING-ASSIGN-1, still S1
and label-blocking: step 0, measure only, when a seat frees."

**S1, label-blocking. Step 0, measure only, when a seat frees.** `repark-functions/src/java_double.rs::rewrite_float_cast`
(`spark_float_stringify`) rewrites the conform `CAST(<text> AS DOUBLE|FLOAT)` before the insert store gate runs, so
every `INSERT INTO` door stores a text into a `DOUBLE` or `FLOAT` column where Spark refuses `CANNOT_SAFELY_CAST`
(ANSI off: an unparsable text stores `NULL`). The gate-first line that closed it in the first step 1 refused mixed
expressions Spark stores (`CASE … '1.5' ELSE 2.5D END`, `nvl('1.5', 1.0D)`, `'1.5' UNION ALL 2.5D`), so it left this
PR. The cells, by count, all stores where Spark refuses and all as main:

| corpus | cells |
|---|---:|
| step 0's grid, with a `VALUES` source (G3 keeps main's plan) | 126 |
| step 0's grid, no `VALUES` source (`sel_lit`, `inline`, `view`, `view_swap` 24; `insertInto`, `writeTo` 18) | 42 |
| the new rows, `DOUBLE`/`FLOAT` cells unlike Spark | 354 (G1 266, G3 16, no seat 72) |

The first step 1 counted 184 such grid cells; 16 of them (`IN`/`EXISTS` subqueries, where the text is not stored)
stay on Spark through the seat.

## Delta 1 (2026-12-01)

The owner, 2026-12-01, after the verifier's FAIL, verbatim:

> 2. #1458: one more delta, fresh builder, fence 260. Merge main first and replay every grid on the merged package. F1/F2: in an NTZ-built session a VALUES holding a timestamp constant keeps main's plan. F3: G4 may widen to any UNION whose arms differ in a column's type; report the cells given back. F4: a nested target with a non-nested source declines. F5: a set operation other than UNION holding a VALUES declines. F6 is a named exception with an S3 card line and no code. F7-F9 go in. The verifier's attack corpus becomes a third grid, and both builder grids add NTZ-session jobs. Fresh verifier: replay all three corpora and attack each new key from both sides. Merge on PASS, green CI and 0 off outside F6. This is the last round: a silent wrong store at the re-check parks it.

Main `2e9623e30` merged first (`533a9c93d`); on the merged package grid and grid2 answer as build 2's head did
(1,622 and 220 onto, 0 off) but for 18 `DATE` grid cells that STORE-TIMESTAMP-UTC-1 (#1457) put on Spark on main too.
Head `9f9c29722`, 257 added product lines (fence 260). The new keys:

- **G1-ntz (F1/F2):** in a session built `TIMESTAMP_NTZ`, a `VALUES` holding a timestamp constant (a `TIMESTAMP`,
  `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ` typed literal, the door's NTZ literal cell, a `CAST` of a constant to a timestamp
  type) keeps main's plan. The seat reads the type from the state that plans the statement, before the door's
  `VALUES` cell marker runs.
- **G1, a `CAST` of a timestamp constant to a non-timestamp type** (found by the F1/F2 key cells: `CAST(TIMESTAMP
  '…' AS STRING)` and `AS VARCHAR` failed in the seat in every session, LTZ too) is not a constant.
- **G4 (F3)** sends any `UNION` whose arms differ in a column's type to main's plan (`NULL`-typed arms aside).
- **G3 (F4)** declines a nested target column fed by a non-nested source.
- **G5 (F5)** declines a `VALUES` under `INTERSECT`, `EXCEPT` or `MINUS` (with or without `ALL`).

Measured against main `2e9623e30` on Spark 4.1.2 with Iceberg 1.11.0, every RePark table read back on Spark (grid3
re-measured on Spark in full: 3990 cells, 0 differ from the verifier's recording):

| corpus | cells | main Spark-equal | head Spark-equal | onto | off | unlike both | silent |
|---|---:|---:|---:|---:|---:|---:|---:|
| grid (step 0's 9,086 cells, LTZ sessions) | 9086 | 6883 | 8443 | 1560 | 0 | 643 | 0 |
| grid, the four NTZ sessions | 14396 | 10730 | 12885 | 2155 | 0 | 1511 | 49 |
| grid2 (build 2's 6,576 rows, LTZ) | 6576 | 4139 | 4341 | 202 | 0 | 2235 | 0 |
| grid2, the four NTZ sessions | 10032 | 6015 | 6282 | 267 | 0 | 3750 | 9 |
| grid3 (the verifier's attack corpus, LTZ) and the keys in LTZ | 4174 | 3019 | 3735 | 720 | 4 | 435 | 4 |
| grid3's two NTZ sessions and the keys in NTZ | 1658 | 1060 | 1287 | 229 | 2 | 369 | 14 |

The off cells are F6's six. The silent cells outside F6 are the run-time NTZ class below. Against build 2's counts
(grid 1,622 and grid2 220 onto) the head puts 1,560 and 202 on Spark: the 62 and 18 cells the widened G4 gives back.
The insert corpora (2,116 cells), the all-lanes scoreboard (16,645) and the facade (50,340 cases) move nothing.

**F7, what the corpora ran:** New York LTZ (ANSI on, off), UTC LTZ (on, off), Tokyo LTZ (on); NTZ built in New York
(on, off) and Tokyo (on, off); NTZ set at run time in New York (on). Column types: grid's 12 scalar types, nested
`ARRAY`/`MAP`/`STRUCT` (grid2, grid3, the keys), `BINARY` and wide `DECIMAL` (grid3).

### The cells the new keys give back (card lines)

Each cell moved onto Spark on build 2's seat (the merged package) and the head now answers it as main does (head =
main on every one), so each is unlike Spark:

| new key | cells | head = main | by corpus and family |
|---|---:|---:|---|
| G1 | 12 | 12 | grid3.ntz/key_F1_out 8, grid3/key_F1_out 4 |
| G1-ntz | 143 | 143 | grid.ntz/nested_values 21, grid.ntz/select_values_inorder 6, grid.ntz/select_values_swapped 21, grid2.ntz/multi_row 9, grid2.ntz/zoned 6, grid3.ntz/atk_multi 11, grid3.ntz/atk_swap 8, grid3.ntz/key_F1_in 61 |
| G3 | 24 | 24 | grid3.ntz/key_F4_scalar 12, grid3/atk_swap 6, grid3/key_F4_scalar 6 |
| G4 | 336 | 336 | grid.ntz/nested_values 70, grid/nested_values 62, grid2.ntz/expr_cell 24, grid2/expr_cell 18, grid3.ntz/atk_special 4, grid3.ntz/key_F3 8, grid3/atk_special 8, grid3/atk_union 138, grid3/key_F3 4 |
| G5 | 10 | 10 | grid3.ntz/atk_special 1, grid3.ntz/key_F5_other 4, grid3/atk_special 1, grid3/key_F5_other 4 |

G4's 336 by name, and every other key's, are in `evidence/counts.json` (`delta1.given_back_names`). Most of G4's
are `union_arm` shapes: the table arm's `id` is `INT` and the `VALUES` arm's `9` is `BIGINT`, so the arms differ in
every such cell. 20 pins of the build-2 oracle were those `union_arm` cells and left the oracle.

### F6, the named exception

`WHERE id IN (VALUES ('1'), ('2'))` stays as built (owner, 2026-12-01: a named exception, no code). Spark refuses
`UNRESOLVED_ROUTINE`, main refuses, the head stores two rows. Its six cells: `nyoff-special|-|sp_in_text_key|-`, `nyon-special|-|sp_in_text_key|-`, `nyonntz-temporal|-|sp_in_text_key|-`, `tkyoffntz-temporal|-|sp_in_text_key|-`, `tkyon-temporal|-|sp_in_text_key|-`, `utcon-temporal|-|sp_in_text_key|-`. The S3 card line is written
by the records clerk on main.

### Run-time NTZ sessions

With `spark.sql.timestampType` set by `conf.set` after an LTZ build, RePark resolves the type at build only
(`repark.spark.session.timestamp_type`: store-only at run time), so the engine, its DDL and the seat stay LTZ: a bare
`TIMESTAMP` column is `timestamptz` on RePark and `timestamp` on Spark. 70 cells store where main refuses and
Spark's run-time NTZ table holds another column type; in each the head stores what Spark stores for the statement in
an LTZ session (67 equal Spark's NTZ answer at the session wall; the other 3 are
the New York DST-gap wall `2024-03-10 02:30`). Named in `evidence/counts.json` (`delta1.runtime_ntz_class`).
