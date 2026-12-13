# Card STORE-STRING-ASSIGN-1: a `VALUES` string is stored where Spark refuses

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's word of 2026-11-29, verbatim: "Whether this is already on a card: main stores `INSERT INTO t VALUES (9, '2024-06-15')` into a DATE column where Spark refuses with CANNOT_SAFELY_CAST. If it is not, card it and ask me the rating."

**Status:** part 2 (the G1 narrowing and seat C, the `DOUBLE`/`FLOAT` text gate) built 2026-12-02 (below); delta 2, the last, built 2026-12-01; delta 1 built 2026-12-01; built 2026-11-30 with [VALUES-POSITION-CAST-1](values-position-cast-1-card-2026-11-29.md), seat A′ with G1 widened and the gate-first line dropped (the owner, 2026-11-30: "widen G1 and drop the gate-first line from this PR; fence 220"). Rated and filed 2026-11-29. The `DOUBLE`/`FLOAT` text gate is its own unit under this card (below).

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

BOOLEAN, BIGINT, DOUBLE, TIMESTAMP, `TIMESTAMP_NTZ`, ANSI off on the 27 shapes, the DataFrame writers and `MERGE`. `UPDATE` was measured on 2026-12-04 ([below](#the-update-part-g9-003-2026-12-04)).

## PR #1458 parked (2026-12-01)

The last delta (head `7cb38f586`: keys for NTZ-built sessions, `UNION` arms of different types, nested targets from scalar sources, and `INTERSECT`/`EXCEPT` holding a `VALUES`; three grids with NTZ sessions, 0 cells off Spark outside F6) failed its last-round re-check on 2026-12-01 with 3 class (a) findings, 58 cells. The owner's words of 10:20Z park it: "This is the last round: a silent wrong store at the re-check parks it." It stays as a draft.

- **F-A, a silent wrong store:** `INSERT INTO t SELECT k, array(x) FROM VALUES ('5', 9) AS v(x, k)` into `ARRAY<INT>` stores `[5]` on the head, where Spark refuses `CANNOT_SAFELY_CAST` and main refuses; also `[2.5]` into `ARRAY<DOUBLE>`, a date into `ARRAY<DATE>`, and through a join; all 8 sessions. The nested-target key declines only a scalar source, and the store-assignment check does not look inside a list. Main already stores `[5]` from `SELECT 9, array('5')`, with no `VALUES`.
- **F-B:** a `VALUES` reached through a CTE under `INTERSECT` or `EXCEPT` escapes the set-operation key; with ANSI on, Spark and main store and the head refuses (35 cells).
- **F-C:** a nested `UNION` whose first arm is a bare `NULL` hides the arms' type difference; with ANSI on, Spark and main store and the head refuses (15 cells).
- The owner named the 70 run-time `TIMESTAMP_NTZ` cells an exception (2026-12-01, 17:05Z). The re-check measured 68 more of the same class in its own attack, and 18 where Spark refuses `CAST(<number> AS TIMESTAMP)` in such a session and the head stores.
- **Card line (head = main, unlike Spark):** in a session built with `TIMESTAMP_NTZ`, `VALUES (9, NULL), (10, DATE '2024-06-15')` into a `TIMESTAMP_LTZ` column: main stores UTC midnight, Spark stores midnight in the session zone, and the head refuses with an internal error (6 cells).

STORE-STRING-ASSIGN-1 and VALUES-POSITION-CAST-1 stay open and label-blocking. Part 2 of this card waits with them.
Delta 2 (below) answers F-A, F-B and F-C.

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
- **G4:** a `UNION` puts a text column beside a non-text one (build 2's wording; widened by delta 1 and delta 2,
  below).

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
- **G4 (F3)** sends any `UNION` whose arms differ in a column's type to main's plan (`NULL`-typed arms aside: delta
  1's wording; delta 2 looks through them, below).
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

## Delta 2, the last (2026-12-01)

The owner, 2026-12-01, about 20:40Z, verbatim:

> Q1. #1458: one more delta, and it is the last.
>   - It may only widen a decline or tighten the store check. It takes no new
>     shape. Report the cells given back to main.
>   - The bar is set before the build: F-A, F-B and F-C closed, and 0 cells off
>     Spark on the four grids and the unseen set. The re-check replays that bar.
>     It is not a new open attack.
>   - The run-time NTZ exception is by class, not by cell id: any cell in a
>     session that sets the timestamp type after the session is built. It
>     covers the 70, the 68 more, and the 18 where Spark refuses and the head
>     stores. The label text names that class as not covered.
>   - Merge on PASS, green CI and that bar. If it fails, #1458 closes, and
>     STORE-STRING-ASSIGN-1 and VALUES-POSITION-CAST-1 become one named input
>     condition in the label and go to the typing sketch.
>   - Part 2 stays held until #1458 merges or closes.

Main `cb4a87839` merged first (`dab61248d`); on the merged package the re-check's attack corpus (grid 4, 5,584 cells)
answers as the head at `7cb38f586` did, cell for cell. Head `6b1108cb8` changes `insert_values_source.rs` only
(+85 / -21 lines; the seat is 317 lines, 322 product lines against main). Three declines widen; the seat takes no
new shape:

- **F-A, G3:** a nested target column declines when its leaf types are not the source's leaf types (lists by
  element, maps by key and value, structs by position with the same field names; text types agree with each other).
  Delta 1's G3 declined only a non-nested source.
- **F-B, G5:** a source that holds a `VALUES` and any `INTERSECT`, `EXCEPT` or `MINUS` (with or without `ALL`) keeps
  main's plan, so a `VALUES` reached through a CTE, a chain of CTEs, an alias or a subquery declines too.
- **F-C, G4:** `arms_differ` looks through a `NULL`-typed arm (a nested `UNION`, a projection of a column, an alias,
  a filter, sort, limit or `DISTINCT`) to every leaf arm; an arm it cannot see through counts as differing.

The bar, set before the build, measured against main `cb4a87839` (replayed in full: 0 of 51,506 cells differ from
the recordings) on Spark 4.1.2 with Iceberg 1.11.0, every RePark table read back on Spark:

| corpus | cells | onto | off | silent |
|---|---:|---:|---:|---:|
| grid, LTZ and the four NTZ sessions | 23,482 | 3,715 | 0 | 49 run-time NTZ |
| grid2, LTZ and the four NTZ sessions | 16,608 | 469 | 0 | 9 run-time NTZ |
| grid3 and the keys, all sessions | 5,832 | 949 | 6 F6 | 6 F6 + 12 run-time NTZ |
| grid 4 (the re-check's attack corpus), 12 counted sessions | 4,188 | 711 | 0 | 0 |
| grid 4, the 4 run-time NTZ sessions | 1,396 | 254 | 18 | 68 |

- **F-A, F-B and F-C closed:** 0 cells of each in any session, the run-time NTZ sessions included.
- Grids 1-3: the off and silent set (76 cells) and the class counts equal delta 1's head; the re-check compared
  those, not every cell.
- The unseen set (704 cells, eight sessions): 0 off, 0 F-A/F-B/F-C cells off, `BAR PASS`.
- No cell stores a value neither main's nor Spark's, and no main refusal becomes a stored value Spark does not
  store, outside the run-time NTZ class and F6.
- The insert corpora (2,116 cells), the all-lanes scoreboard (16,645) and the facade (50,510 cases) move nothing.

### The run-time NTZ exception, by class

Per the owner's words above, the exception is the class of every cell in a session that sets the timestamp type
after the session is built, not a list of cells. Measured in it: grids 1-3 70 cells (main refuses, the head stores
Spark's LTZ-session answer; 10 of them, the `exists` and `in_sub` shapes, copy the table's seed row, so they equal a
value main stores in that session only through the seed); grid 4 68 more and 18 where Spark refuses
`CAST(<number> AS TIMESTAMP)` (`DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`, `TIMESTAMP` being NTZ there) and the head
stores the LTZ answer. The label text names the class as not covered.

### The cells delta 2 gives back to main (card lines)

Grids 1-3 give back none. The unseen set gives back 152 (G3 88, G4 40, G5 24; 64 of them controls), each now
answering as main (the re-check's lists). In grid 4, each cell below moved onto Spark at `7cb38f586` and now answers as main does
(unlike Spark):

| key | newly declined | of them unlike Spark | given back | families |
|---|---:|---:|---:|---|
| G3 (F-A) | 112 | 64 | 56 | `arr_num`, `arr_dec`, `map_num`, `map_numkey`, `st_num`, `st_struct`, `st_swapnames_int`, 8 each |
| G4 (F-C) | 147 | 64 | 56 | `nf_text` 11, `nf_date_ts` 10, `nf_num` 8, `nf_dec` 8, `nf_bool_num` 8, `nf_ntz_ltz` 5, `nf_multi` 3, `nf_sel` 3 |
| G5 (F-B) | 416 | 99 | 21 | `CTE.text.intersect` 6, `CTE.text.except_all` 6, `CTE.text.except` 3, `CTE.text.intersect_all` 3, `NS.union_in_cte_intersect` 3 |

G3's 56 hold a leaf of another type (`BIGINT` or a decimal into `INT`, struct fields by another name or type): Spark
stores, main refuses (VALUES-POSITION-CAST-1). G5's 21 and most of G4's are the ANSI-off halves of F-B and F-C, where
Spark refuses and main stores. Names: `evidence/counts.json` (`delta2.given_back`).

### F6, named

`WHERE id IN (VALUES ('1'), ('2'))` stays the owner's named exception (2026-12-01, no code): Spark refuses
`UNRESOLVED_ROUTINE`, main refuses, the head stores two rows; the same six grid3 cells.

### Card line (head = main's place, unlike Spark)

In a session built `TIMESTAMP_NTZ`, `VALUES (9, NULL), (10, DATE '2024-06-15')` (and the `CAST('2024-06-15' AS
DATE)` spelling) into a `TIMESTAMP_LTZ` column: Spark stores midnight in the session zone, main stores UTC midnight,
the head refuses with DataFusion's internal error `cannot convert text Timestamp(µs) into byte Timestamp(µs, …)`
(6 grid 4 cells, unchanged by delta 2).

**Cost** (six alternating runs per side, one exclusive hold each): the release profile, which ships, is under
1.15 on all five shapes (`VALUES` 10,000 rows 0.796, the same with a G1 decline 0.817, `INSERT … SELECT` 1,000,000
rows 1.026, a 1,000-row `VALUES` join 0.949, one row 1.091 at 1 ms resolution). The release-fast pair measured 1.230
and 1.217 on the two 10,000-row shapes, which the delta does not reach (the G1 shape declines before any changed
line); delta 1's seat on the same main measured level with main in the same diagnostic hold.

## Part 2 (2026-12-02): the G1 narrowing, then seat C

The owner's words, verbatim. 2026-12-01, about 01:55Z, item 4:

> 4. STORE-STRING-ASSIGN-1 part 2, after #1458 merges: the G1 narrowing
>    (fence 30), then seat C (fence 260), as two commits each measured. Cost is
>    re-measured with the box to itself, a one-row insert included, before any
>    pin. The walker refuses nothing it does not model. If seat C halts, the
>    narrowing ships alone.

2026-12-01, about 13:45Z:

> 2. The verifier writes its attack grid before the build and keeps a
>    small unseen set inside the label for the check.
> 3. "No cell moves off Spark" binds inside the label. Outside it a moved
>    cell is a card line, unless a refusal becomes a stored value Spark
>    does not store; that still halts.
> 4. Record text cannot fail a PR. The builder fixes it in one commit with
>    no re-check.

Built on main `5bc8993b9` (#1458 merged) by `claude-opus-5-5`. Every corpus was measured against main's package on
Spark 4.1.2 with Iceberg 1.11.0, every RePark table read back on Spark.

**The G1 narrowing: `3e6c2b84e` and its fix `8dbd60994` (30 added product lines, 28 + 2, fence 30; `8dbd60994`'s commit message says 29, and commit messages stay as
written).** A lone non-constant
`VALUES` cell takes the seat when every value it is built from (a literal, a `CAST` to a non-nested type, the door's
`TIMESTAMP_NTZ` literal; `NULL` aside) has the cell's own DataFusion type
(`insert_values_source.rs::values_typed_alone`): no implicit coercion decides its type, so Spark's inline table types
it the same. These keep main's plan (G1): a `nullif` (Spark refuses
`INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE`), a `CASE`/`coalesce`/`if`/`nvl` mixing a text with
another type (Spark's type follows the ANSI mode), a `CAST` to a nested type over values of other types, a
non-constant cell beside another non-`NULL` row, a cell whose text names a timestamp (the run-time NTZ class: RePark
cannot see a run-time `timestampType`, and the first try stored 10 such cells where main refuses and Spark's run-time
NTZ session stores an NTZ value; delta 1 widens the rule to a date or a time, below), and every non-constant cell in a session built `TIMESTAMP_NTZ` (G1-ntz). Commit 1 alone moved one facade cell
off Spark (`test_ice_struct_pairing_1_round3.py`, `r3_misc|explicit_cast_values`: `CAST(named_struct('a', '5', 'b',
'y') AS STRUCT<a: BIGINT, b: STRING>)`, which Spark and main store and the narrowing refused); `8dbd60994` judges a
`CAST` to a nested type by the values inside it and gives that shape back to main (4 counted grid cells, 1 run-time
NTZ cell, all `nx_explicit_cast|swap`, onto at `5d61a1f94`, now as main).

**Seat C: `5d61a1f94` (29 added product lines, fence 260).** A text column into a `FLOAT` or `DOUBLE` column takes the
seat, whatever G1 and G4 say, where #1468's walk (`insert_gate.rs::text_origin`, the `InsertTextStore` walk) proves
the column is text: a text literal, `NULL`, `CAST(… AS STRING)`, `||` or a listed string function, through
projections, aliases, filters, sorts, joins, CTEs and all-text `UNION` arms. `InsertTextStore` then refuses it
`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` through #1468's matrix call, in both ANSI modes, on every `VALUES`
door. A text the walk cannot prove keeps main's place (G3). The gate's `VALUES` arm judges a cell with the walk's own
expression rules, so a text function in a `VALUES` refuses on every door. The ANSI-on controls, `CAST`, `try_cast`, a
numeric `VALUES` and a `STRING` target keep storing.

### Measured

Each commit against main `5bc8993b9`; an `onto` cell joined Spark's answer and an `off` cell left it. The
run-time NTZ class (any session that sets the timestamp type after it is built) is counted apart. In these grids 0
of its cells turned a refusal into a stored value at any commit, but the verifier's attack found 13 at `8dbd60994`,
which delta 1 gives back to main (below).

| corpus | cells | `3e6c2b84e` onto / off | `5d61a1f94` onto / off | head `8dbd60994` onto / off |
|---|---:|---:|---:|---:|
| the attack grid, part 1 (the narrowing), counted | 6,659 | 524 / 0 | 564 / 0 | 560 / 0 |
| the attack grid, part 1, run-time NTZ class | 1,213 | 205 / 0 | 225 / 0 | 224 / 0 |
| the attack grid, part 2 (seat C) | 4,088 | 8 / 0 | 956 / 0 | 956 / 0 |
| #1458's grid, grid2, grid3 and keys, all sessions | 45,922 | 401 / 5 (4 counted, 1 run-time NTZ: the nested-cast shape) | not run to the end | 866 / 0 |
| #1458's grid 4 (counted 4,188, run-time NTZ 1,396) | 5,584 | 0 / 0 | 0 / 0 | 0 / 0 |
| #1458's unseen set | 704 | 0 / 0 | 0 / 0 | 0 / 0 |
| the insert corpora (seven scripts) | 2,116 | 0 moved | 0 moved | 0 moved |
| #1468's grid | 3,680 | 0 / 0 | 200 / 0 | 200 / 0 |
| the Spark-door scoreboard, all 51 lanes | 16,645 | 0 / 0 | 0 / 0 | 0 / 0 |
| the facade (`--timeout=900`) | 50,587 / 50,634 | 1 new failure | not run | PASS, the 4 allow-listed only |

- **Commit 1 alone** moved 5 grid2 cells and 1 facade cell off Spark, all one shape: `VALUES (…, CAST(named_struct('a',
  '5', 'b', 'y') AS STRUCT<a: BIGINT, b: STRING>))`, which Spark and main store and the narrowing refused. `8dbd60994`
  gives that shape back to main; at the head the same cells answer as main.
- **The head's onto cells, part 1 (560):** text functions into a non-text column refuse `CANNOT_SAFELY_CAST` as
  Spark does (`key.t` 135, `res.narrow` `x_concat` 116 and `x_trim` 116, the `DOUBLE`/`FLOAT` ones through seat C);
  `CAST(<expression> AS <type>)` (`key.c` 27, `x_cast_expr` 32), `coalesce(<typed>, NULL)` (`key.co` 72,
  `x_fn_typed` 30), `nvl(NULL, <typed>)` (`x_nvl_null` 14) and same-type functions (`key.f` 18) in swapped, joined and
  subquery shapes store Spark's value where main cast by position.
- **The head's onto cells, part 2:** text into `DOUBLE`/`FLOAT` through `VALUES` on every modelled shape (`text.door`
  532, `text.more` 264, `text.multi` 60, #1468's boundary cell 76, two text `UNION` arms 16) and 8 `STRING`-target
  controls the narrowing put on Spark.

**Cost** (one `measure.sh exclusive` hold, 11:05-11:18Z, six alternating runs per side, median seconds; the
one-row shape is the mean of 200 inserts in a loop, in microseconds):

| shape | release main | release head | ratio | release-fast main | release-fast head | ratio |
|---|---:|---:|---:|---:|---:|---:|
| one row, `VALUES (i, 1.5D, DATE'2024-01-01')` | 39,894 µs | 39,627 µs | 0.993 | 42,763 µs | 42,434 µs | 0.992 |
| 10,000-row `VALUES`, constants (seated) | 6.972 | 6.961 | 0.998 | 5.812 | 7.195 | 1.238 |
| 10,000-row `VALUES`, one expression row (G1) | 7.247 | 7.263 | 1.002 | 6.137 | 7.494 | 1.221 |
| 10,000-row `VALUES`, every row an expression (G1) | 9.755 | 9.763 | 1.001 | 8.858 | 10.262 | 1.159 |
| `INSERT … SELECT` of 1,000,000 rows | 0.048 | 0.048 | 1.006 | 0.049 | 0.047 | 0.967 |
| 1,000-row `VALUES` join over 1,000,000 rows | 0.336 | 0.334 | 0.995 | 0.344 | 0.360 | 1.047 |

The release profile, which ships, is under the 1.15 bar on every shape. The release-fast pair repeats #1458's gap
(1.230 and 1.217 there) on the 10,000-row shapes; two of them take main's plan on both sides (G1 declines a
multi-row expression column before planning), so the gap is the two builds' layout, not the seat (main's
release-fast package was built in another target directory).


### What stays unlike Spark (card lines, head = main)

- **Part 1 (the narrowing), counted:** 4,350 of 6,659 cells, all as main: the kinds the narrowing keeps (`nullif`
  215 `key.k`, the mixed `CASE`/`coalesce`/`if`/`nvl` keys, `key.pair` expression rows beside literal rows, the
  `res.keep` residue 1,884) and the `res.narrow` cells whose cell is coerced or names a timestamp (1,262).
- **Part 2 (seat C), 488 cells, all as main:**
  - the ANSI-off controls: `CASE … '1.5' ELSE 2.5D END` and `nvl('1.5', 1.0D)` (80) and `'1.5' UNION ALL 2.5D`
    (20) store where Spark refuses (the common type is `STRING` with ANSI off); the walk does not model a
    conditional's ANSI-off type, so it refuses none of them; the controls on swapped, subquery and `union_arm`
    shapes main answers otherwise (64 `SILENT`, 16 + 4 refused where Spark stores) stay as main;
  - text beside a `DOUBLE` row in one `VALUES` (`tnum`, `numt`: 80, Spark refuses `INCOMPATIBLE_TYPES_IN_INLINE_TABLE`
    or `CANNOT_SAFELY_CAST`), G1's rows of two kinds and the DataFrame writer;
  - a multi-row text `VALUES` whose first text cell carries the door's `VALUES` cell marker (`mcollist_rev`, 20):
    the walk cannot see through the marker, so G3 keeps main;
  - shapes the walk does not model: `max(c)` (`agg`, 28), a scalar subquery (`scalar_pos2`, 28), a text arm beside
    a table arm (`union_tab`, 20, ANSI off), and #1468's mixed boundary cell (4);
  - nested text leaves (`array('1.5')` into `ARRAY<DOUBLE>` and kin, 48) and the swapped nested and `STRING`-target
    cells main already refuses (24 + 12);
  - `delete_sub` (32) and `union_arm` (8): main refuses where Spark answers, unchanged.

Evidence: [task/wo/store-string-assign-1/](../../../wo/store-string-assign-1/) (`counts.json` `part2`,
`mutants.json` M16-M21).

### Delta 1 (2026-12-02): a cell named by a date or a time keeps main's plan

The owner's words, verbatim. 2026-12-02, about 10:39Z: "Yes on 1 and 2 and 4". Item 2 set the merge terms:

> Merge words. Unit 1b's PR and the NTZ DELETE unit's PR merge on a fresh
> verifier's PASS, green CI and 0 cells off Spark. On a verifier FAIL of
> #1468, unit 1b or the DELETE unit: one delta on the verifier's findings
> only, then a fresh re-check. A second FAIL parks the PR for me.

**The finding (class (a)).** In the run-time NTZ class (a session built `TIMESTAMP_LTZ` that then sets
`spark.sql.timestampType` to `TIMESTAMP_NTZ`), a `VALUES` cell typed `DATE` going into a `TIMESTAMP` column on the
`swap`, `scalar_sub` or `cte` shape was refused by main and stored by `8dbd60994`, as a value Spark does not store
(Spark's column is NTZ and holds `2024-06-15 00:00:00`; RePark's is LTZ and held `2024-06-15T04:00Z`). Four forms do
it: `coalesce(DATE'…', NULL)`, `CAST(concat('2024-06-15', '') AS DATE)`, `greatest(DATE'…', DATE'…')` and
`last_day(DATE'…')`: 13 cells in the verifier's attack. The timestamp-text rule read only the cell's text, a `DATE`
expression never names a timestamp, `values_typed_alone` accepted it (every value is `Date32`), and the run-time type
never reaches `state.config_options()`.

**The fix: `99145d05a`.** `rows_unlike` keeps main's plan (G1) for a non-constant cell whose text names `DATE`,
`TIME`, `NOW` or `TODAY`, in place of `TIMESTAMP` alone, whatever the target column and whatever the session reports.
A date- or time-typed cell that passes `values_typed_alone` is built from `CAST`s and typed literals that name their
type, or from `now()`, `today()`, `current_date()` and kin, so nearly every one of them now takes main's plan. The
re-check found three kinds with no typed leaf that name no word and still take the seat: a scalar subquery over a
`DATE` column (`(SELECT max(x) FROM src)`), a registered Python UDF that returns a date, and a typed `NULL` such as
`coalesce(NULL, NULL)`. The first two refuse on the head, on main and on Spark alike; the third is the re-check's
near-miss below. Constant cells
are untouched (`constant_kind` decides first). The narrowing stays at its count: one closure line added, the
`DFSchema` line folded into `ty`; `git diff --numstat 5bc8993b9 HEAD` gives `insert_values_source.rs` 46 added lines
before and after the delta (the narrowing 30 of 30 by commit, 28 + 2; 27 lines blamed to it at the head).

**Measured** (package `pkg-d1-99145d05`, against main `5bc8993b9` and the head before the delta, `8dbd60994`):

| corpus | cells | head `8dbd60994` onto / off / refusal stored | delta 1 onto / off / refusal stored |
|---|---:|---:|---:|
| the verifier's attack (`atk`), counted | 10,032 | 1,500 / 0 / 0 | 1,488 / 0 / 0 |
| the verifier's attack (`atk`), run-time NTZ | 1,672 | 292 / 0 / 1 | 290 / 0 / 0 |
| the verifier's attack (`atk2`), counted | 756 | 120 / 0 / 0 | 0 / 0 / 0 |
| the verifier's attack (`atk2`), run-time NTZ | 189 | 28 / 0 / 12 | 0 / 0 / 0 |
| the verifier's attack (`atk3`), counted / run-time NTZ | 52 / 13 | 4 / 0 / 0, 1 / 0 / 0 | the same |
| the attack grid, part 1, counted | 6,659 | 560 / 0 / 0 | 526 / 0 / 0 |
| the attack grid, part 1, run-time NTZ | 1,213 | 224 / 0 / 0 | 214 / 0 / 0 |
| the attack grid, part 2 | 4,088 | 956 / 0 / 0 | 956 / 0 / 0 |
| #1458's grid, grid2, grid3 and keys, all sessions | 45,922 | 866 / 0 / 0 | 846 / 0 / 0 (20 `grid2` cells given back) |
| #1458's grid 4 (counted 4,188, run-time NTZ 1,396) | 5,584 | 0 / 0 / 0 | 0 / 0 / 0, bar PASS |
| #1458's unseen set | 704 | 0 / 0 / 0 | 0 / 0 / 0, bar PASS |
| the insert corpora (seven scripts) | 2,116 | 0 moved | 0 moved |
| #1468's grid | 3,680 | 200 / 0 / 0 | 200 / 0 / 0 |
| the Spark-door scoreboard, all 51 lanes | 16,645 | 0 / 0 | 0 / 0 |
| the facade (`--timeout=900`) | 50,646 | PASS | PASS, the 4 allow-listed only |

The 13 finding cells now refuse as main does; no refusal on main became a stored value in any session; no cell left
Spark's answer in a counted session. In the builder's corpora, against `8dbd60994` the delta changes 239 cells, all to
main's answer: the 13, the 206 below and the 20 `grid2` cells (`DATE` expression cells on the same shapes). The
re-check found 46 more counted cells, all ANSI off, in seat C: text cells into `DOUBLE` or `FLOAT` whose text names a
word (`upper('today')`, `lower('NOW')`, `trim(' date ')`, `concat('1', 'TIME')`, `concat('1.5', 'date')`,
`CAST(current_date() AS STRING)`). Each went from Spark's refusal at `8dbd60994` to main's stored `NULL`.

**Given back to main (card lines, head = main, unlike Spark):** 206 cells (166 counted, 40 run-time NTZ) beyond the
13, every one a non-constant `DATE` cell on a shape where main casts by position, refused where Spark stores: the
verifier's attack 14 and 148 (`atk` `narrow` `cast_cat_date|swap` into `DATE`, `STRING` and `TIMESTAMP`; `atk2` the four
forms into `DATE`, `TIMESTAMP` and `TIMESTAMP_NTZ` on `swap`, `scalar_sub`, `cte` and `join`), and the attack grid's
44 (`key.c` `c_expr` and `key.co` `co_typed` into `DATE`, `res.narrow` `x_cast_expr` and `x_fn_typed` into `DATE`, on
`swap`, `scalar_sub` and `cte`). The PR's two `narrow_coalesce_typed_swapped` pins became `given_back_coalesce_date_swapped`
(main's refusal, Spark's store recorded beside it). Lists: `counts.json` `part2_delta1`.

**Cost** (one `measure.sh exclusive` hold, 16:41-16:48Z, six alternating runs per side, release profile, median
seconds; the one-row shape is the mean of 200 inserts, in microseconds): one row, `VALUES (i, 1.5D, DATE'2024-01-01')`,
main 42,310 µs, delta 42,111 µs, ratio 0.995; 10,000-row `VALUES` of constants 8.135 / 6.533 (0.803); the same with
one expression row (G1) 7.478 / 6.142 (0.821); every row an expression (G1) 10.719 / 9.171 (0.856). All four are
under the 1.15 bar. The two package builds' layouts differ (main's release package measured 6.972 s on the first
shape at 11:05Z), so the ratios under 1 are not the delta's. Outside the bar: `INSERT … SELECT` of 1,000,000 rows
0.067 / 0.094 (1.405, runs from 0.051 to 0.257 s; the statement holds no `VALUES`, so `takes_seat` returns before
the changed line) and a 1,000-row `VALUES` join 0.367 / 0.404 (1.101). The 1.405 did not reproduce: the re-check timed
`INSERT … SELECT` with twelve runs per side under one hold, 0.0458 / 0.0469 s (1.024), and the join at 0.992.

**Pins.** 14 cells measured on Spark 4.1.2 under the oracle's `part2` key: the 12 finding statements (the four forms
on `swap`, `scalar_sub` and `cte`) in the run-time NTZ class (`kept_rtntz`) and the given-back pair (`given_back`),
each with main's answer; `test_the_part2_cell_keeps_mains_refusal_where_spark_stores` asserts main's refusal and that
Spark stores. Rust: `the_narrowing_keeps_the_planner_for_a_cell_named_by_a_date_or_a_time` (the four forms, `now()`,
`today()`, `current_date()`; a `DATE` constant still takes the seat), and `coalesce(DATE …)` left
`the_narrowing_seats_a_cell_its_own_values_type`. Mutants: M22 (the decline dropped; 1 Rust pin red) and M22-py
(`8dbd60994`'s package; the 14 new pins red).

**Record fixes (class (b)).** The part 2 text above now says: the run-time NTZ class had 0 refusals stored in the
builder's grids but 13 in the verifier's attack; the first try's 10 cells were refused by main only, and Spark stores
them; an `onto` cell joined Spark's answer and an `off` cell left it; and `8dbd60994`'s commit message says 29 lines
where the count is 30 (commit messages stay as written).


**The fresh re-check (2026-12-02, Opus 5.5 high): PASS, 0 class (a).** The 13 finding cells refuse as main does. No
cell left Spark's answer in a counted session in any corpus, and no refusal on main became a value Spark does not
store. Its own attack (`atk4`, 11,520 cells; `atk5`, 384) added these card lines:

- **The 46 seat C give-backs above:** head = main, stored `NULL` where Spark refuses `CANNOT_SAFELY_CAST` (ANSI off).
- **An interval into `STRING`** (`INSERT INTO t VALUES (9, INTERVAL '1' DAY)`; 30 counted and 10 run-time NTZ cells on
  the direct, reversed-column, star, `UNION ALL` and join doors): Spark stores `INTERVAL '1' DAY`, main stores
  `1 days`, and the head refuses `repark_insert_store_assignment` (the narrowing seats the interval and conform's store
  gate refuses it). Head and main differ, and both are unlike Spark.
- **`coalesce(NULL, NULL)` into `TIMESTAMP` in the run-time NTZ class** (`swap`, `cte`, `scalar_sub`; 6 cells): main
  refuses by position, while the head and Spark both store `NULL`. The tables differ only in the seed row, which
  RePark writes into an LTZ column (the class's existing card line).

## The `UPDATE` part (G9-003, 2026-12-04)

**Ratings.** Two lines, both S1 and label-blocking; ledger row R-STN-10 ("into `DECIMAL` through `UPDATE`").

1. **Text into a typed column** (the owner's proxy, 2026-12-03, in the owner's stead), verbatim:

   > Q2. ADOPT, with a stall rule. G9-003 is the UPDATE part of STORE-STRING-ASSIGN-1, S1, label-blocking; built after Q1 with the same pattern; merge on PASS and green CI.
   >  Why: it stores 1.56 from '1.555' where Spark stores nothing, the same class the owner rated S1 and label-blocking for INSERT.

2. **The qualifier skip** (the owner, 2026-12-04 about 00:35Z): an `UPDATE` whose `SET` target or value is written as
   `alias.col` or `table.col` skipped the store check for every source type. #1485 turns 31 copy-on-write refusals
   into stored values Spark refuses (`INT` into `DATE` stores `1970-01-08`, `DATE` into `INT` `19724`, `TIMESTAMP`
   into `BIGINT` raw microseconds); v1.5.8 stores them on merge-on-read already. Writing the column bare does not
   help on v1.5.8: a value naming a mixed-case column skips the check too (delta 1, A1).

**Release.** v1.5.8 does not carry the fix; v1.5.9 carries it with #1485 (the owner, 2026-12-03 and 2026-12-04).

**Spark's rule (measured on Spark 4.1.2).** A source Spark types as `STRING` (a literal, a `STRING` column, a text
function, `CAST(… AS STRING)`, `CAST(NULL AS STRING)`) into `DECIMAL`, an integer type, `DOUBLE`, `FLOAT`, `DATE`,
`TIMESTAMP`, `TIMESTAMP_NTZ` or `BOOLEAN` refuses with `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` and leaves the
table unchanged, in both ANSI modes, both write modes, format v2 and v3, partitioned or not, every `WHERE` shape and
under an alias or the table name. An untyped `NULL` and `CAST(s AS <type>)` store. A branch mixing text with a typed
value (`CASE`, `coalesce`, `if`, `nvl`) stores with ANSI on.

**The fix.** One seat, the Spark door's store gate, which runs before both executors
(`repark-spark/src/update_cast.rs`, assisted by `repark-spark/src/merge/nested_assign.rs`). Initial build
(`75bd9c138`, +22/-11 product lines vs #1485 `23771a120`): judges a `STRING` source into `DECIMAL` when
`insert_gate::text_origin` proves it text (so ANSI-on mixed branches still store), reads qualified `SET` targets
(`SET x.v`, `SET t.v`, `SET ice.db.t.v`) via `nested_assign::unqualified`, plans typing probes over `scope.probe_from`
(the aliased table), and continues past a single unplannable probe instead of returning for the whole statement. It
left two skips open (mixed-case probe columns folded away by DataFusion identifier normalization, and hidden table-name
qualifiers under an alias); delta 1 below closes both. Existing store-assignment matrix and messages, no new conversion
rule. Combined product diff vs `23771a120` at `d042e190c`: **2 files, 100 lines added and 33 removed** (`update_cast.rs`
+85/-26, `merge/nested_assign.rs` +15/-7; band 100, 1 adjacent file <= 20).

### Verifier FAIL and delta 1 (2026-12-04)

The fresh verifier failed PR #1486 (`6ea038d97`, package `75bd9c13`) with two class (a) findings (values Spark refuses
still stored):

- **A1 (mixed-case column in `SET` value skips the gate, 45 attack cells):** `SELECT (<value>) FROM <table>` ran with
  identifier normalization on, so unquoted `Iv` normalized to `iv`, failed to plan, and `continue`d; `UPDATE` then
  case-folded the name and stored (`UPDATE ice.db.m2 SET dt = Iv WHERE id = 1` stored `1970-01-08`; `SET dc = Sv` stored
  `5.00`; Spark refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`).
- **A2 (table name as `SET` target qualifier under an alias skips the gate, 9 attack cells + class (c) line 1):**
  `UPDATE ice.db.b000 AS a SET b000.d = a.i WHERE id = 1` stored `1970-01-08` and `UPDATE t AS a SET t.p = 9` stored `9`
  where Spark refuses `UNRESOLVED_COLUMN.WITH_SUGGESTION` because the alias hides the table name.

**What delta 1 changed (`29a33aaa4`, `d042e190c`, package `d042e190`, `release-fast`):**

1. **`plan_probe` (`update_cast.rs`, also called by `merge/nested_assign.rs::probe_type`):** parses probes with
   `dialect_for_executing_parse`, applies `spark_ast::apply_pregate_judge_rewrites`, and plans through
   `repark_core::column_resolution::plan_statement_with_column_repair(&state, statement, !case_sensitive)` without
   changing the session's `enable_ident_normalization`. Closes A1 for flat and struct-field (`SET st.dt = iv`) targets
   and honors `spark.sql.caseSensitive`. Target column lookup in `refuse_incompatible_update_cast` also checks
   `case_sensitive`, and `nested_assign::unqualified` matches qualifier case exactly when `case_sensitive` is `true`.
2. **`refuse_bad_target` (`update_cast.rs`, before `repeats_a_column`):** refuses unresolved multi-part `SET` targets
   with `nested_assign::unresolved_key` (`UNRESOLVED_COLUMN.WITH_SUGGESTION`) when aliased (`scope.qualifiers.len() == 1`)
   or when unaliased and the leaf matches a table column (`d042e190c`, preserving unaliased missing-leaf residue R-16).
   Covers `t.x`, `db.t.x`, `ice.db.t.x` under an alias (including valid values, closing class (c) line 1), `db.t.x` under
   `AS t`, and unknown unaliased qualifiers (`zz.x`). Controls measured on Spark 4.1.2 hold: `AS T SET t.p = 9` stores
   when `caseSensitive=false` and refuses `UNRESOLVED_COLUMN` when `true`; a struct column named after the table
   (`AS a SET t.p = 9`) updates the struct field (`t.d = a.i` refuses `CANNOT_SAFELY_CAST`); `MERGE … UPDATE SET` controls
   unchanged (108/108).
3. **`is_hidden_ref` (`update_cast.rs`):** closes a regression introduced by `75bd9c138`'s aliased probe on
   `UPDATE ice.db.t AS a SET d = ice.db.t.i` (CoW, MoR, and subquery `WHERE`), where the probe failed and fell through
   to `predicate_dml::rewrite_target_refs_in_expr`, which rewrote `ice.db.t.i` to `a.i` and stored `1970-01-08`. Now
   propagates `UNRESOLVED_COLUMN.WITH_SUGGESTION` when an aliased single-table probe fails naming `` `cat`.`db`.`tbl`. ``.

**Probe-skip audit (P and K families + edges):** `P-probe` (93 cells, 44 shapes) 93 `BOTH-REFUSED` (0 stored); `K` (63
cells, 21 shapes) 54 `BOTH-REFUSED` (`CANNOT_SAFELY_CAST`) + 9 `EQUAL` (0 stored). Every remaining shape where
`plan_probe` returns `Err` (`DIV` parse error, Iceberg metadata columns `[ICE-MC-1]`, `DEFAULT`, wrong-case under
`caseSensitive=true`, case-twin `[AMBIGUOUS_REFERENCE]`, quoted alias case mismatch, missing/unresolved struct-field
value, short hidden table ref `t.i` under alias, `UPDATE ... FROM`) also fails `UPDATE` planning and stores nothing.

**Counts on delta 1 package `d042e190`** (vs #1485 `23771a12`, main `13a92649`, prior head `75bd9c13`;
[evidence/update/counts.json](../../../wo/store-string-assign-1/evidence/update/counts.json)):

| set | main | #1485 | `75bd9c13` | `d042e190` |
|---|---:|---:|---:|---:|
| verifier attack, 517 cells (r1 400 / r2 54 / r3 63): stored where Spark refuses | 113 | 187 | 55 | **0** |
| visible grid, 1,116 cells: stored where Spark refuses | 101 | 104 | 0 | **0** |
| the owner's 224 cells: stored where Spark refuses | 63 | 94 | 0 | **0** |
| pins, 284 prior cells (34 pytest cases): unlike Spark | 122 | 122 | 0 | **0** |
| pins, 96 delta-1 cells (4 pytest groups, 24 Spark-measured shapes): unlike Spark | — | — | 64 | **0** |

- **Verifier attack (517 cells, Spark read-back):** 439 `BOTH-REFUSED`, 65 `EQUAL`, 13 `REFUSED-WHERE-SPARK-ANSWERS`,
  **0 `ACCEPTED-WHERE-SPARK-REFUSED`**, 0 `WROTE-AFTER-REFUSAL`, 0 `SILENT`, 0 moved off vs main or #1485. Vs
  `75bd9c13`: **55 class changes onto Spark** (r1: 1, class (c) line 1; r2: 9, all A2; r3: 45, all A1) + **28 same-class
  error-tag upgrades** (r1: 4, r2: 21, r3: 3).
- **Visible grid (1,116 cells):** 738 `BOTH-REFUSED`, 306 `EQUAL`, 72 `REFUSED-WHERE-SPARK-ANSWERS`, 0 `SILENT`, 0
  moved off, 0 refusal→stored, 0 record diffs vs `75bd9c13`. **`MERGE … UPDATE SET` controls** (block D, 108 cells: 54
  `EQUAL`, 54 `BOTH-REFUSED`): 0 changed.
- **DML grids** (all 6 re-run on `d042e190`, 0 moved off vs #1485, 0 semantic diffs vs `75bd9c13`): struct-field (4,398:
  `ansi=false` 1,894 `EQUAL`, 32 `BR`, 7 `ACC`, 266 `RWSA`; `ansi=true` 1,865 `EQUAL`, 34 `BR`, 36 `ACC`, 264 `RWSA`;
  only 12 random parquet UUID paths in error text), #1477 common-expr (4,856: 958 onto vs grid main, 0 diffs), subquery
  DML (3,435: 1,662 `EQUAL`, 1,606 `RWSA`, 155 `BR`, 12 `ACC`, 0 diffs), signed zero (4,584; 4,080 Spark read-back:
  3,780 `EQUAL`, 330 `BR`, 242 `ACC`, 40 `RWSA`, 192 `SILENT`, 560 onto vs grid main, 0 diffs vs `75bd9c13` and #1485),
  NTZ `DELETE` (1,804: 1,764 `EQUAL`, 40 `SILENT`, 884 onto vs grid main, 0 diffs vs `75bd9c13` and #1485), #1485's
  visible grid (393: 377 `EQUAL`, 7 `BR`, 9 `RWSA`, 0 `UNMATCHED-CHANGED`, 0 diffs vs `75bd9c13` and #1485).
- **#1458's insert corpora** (2,116 cells): 0 moved vs #1485, `75bd9c13`, and main. **Workload replay** (2,510 cells):
  0 moved vs `75bd9c13` and main. **Owner's 224 cells:** 178 `BOTH-REFUSED`, 44 `EQUAL`, 2 `RWSA` (letter-case alias,
  S2), 0 diffs vs `75bd9c13`.
- **Facade** (`--timeout=900`, 5 disjoint slices covering all 14 dirs): PASS — 51,265 cases (50,267 passed, 823
  skipped, 171 xfailed, 4 failed = the 4 allow-listed, 0 timing flakes, wall sum 1,265 s); `test_store_string_assign_1_update.py`
  with the 96 new delta-1 pins (380 cells total): 38/38 passed (9 s).
- **Spark-door scoreboard** (51 lanes, 17,264 definitions, 16,645 comparable cells, batch sizes 192 and 97, 0 flaky on
  both sides, controls ok): 9,238 `EQUAL` (55.50%: ANSI on 4,524, off 4,714); 0 moved on, 0 moved off, 0 changed still
  unlike, 0 uncounted vs both #1485 and `75bd9c13`.
- **Cost** (1,000,000 rows, format v2, `release-fast`, one exclusive hold, `2026-12-04T06:38:22Z..06:39:16Z`, six
  alternating rounds per side, bar 1.15×, max **1.026×**, identical post-`UPDATE` sums): copy-on-write `one_row`
  0.2000 s → 0.1969 s (0.984×), `ten_pct` 0.2411 s → 0.2467 s (1.023×); merge-on-read `one_row` 0.1549 s → 0.1589 s
  (1.026×), `ten_pct` 0.2855 s → 0.2854 s (1.000×). Prior `75bd9c13` hold (`01:57:25Z..01:58:18Z`): 0.975×–1.057×.
- **Pins and mutants** ([evidence/update/mutants.json](../../../wo/store-string-assign-1/evidence/update/mutants.json)):
  380 Spark-measured facade cells (284 prior + 96 delta 1 across 24 shapes × 2 write modes × 2 ANSI modes; 64/96 red on
  `75bd9c13`, 0/380 on `d042e190`) + 6 Rust tests (2 added in delta 1; 15/15 in `tests::update_cast`). Mutants M1–M6
  all killed (M1: 3 red, M2: 4 red, M3: 1 red, M4: 2 red, M5: 1 red, M6: 1 red; tree restored after each).

**Card lines (unchanged, head = main, unlike Spark).**

- **A branch mixing text with a typed value, ANSI off (outside the label: ANSI off):** Spark types it `STRING` and
  refuses into `DECIMAL` (`CASE`, `coalesce`, `if`, `nvl` measured); main and the head store `1.56`. Into other typed
  targets the gate refuses `CASE` by DataFusion's type and `coalesce`/`nvl` store. Not in this unit.
- **An alias written in another letter case** (`UPDATE t AS A SET a.i = A.x`): Spark answers, RePark refuses
  (S2, the owner, 2026-12-04).
- **The 72 `REFUSED-WHERE-SPARK-ANSWERS` cells of the grid** (text mixed with a typed branch into non-`DECIMAL` targets,
  the fork path's `CAST(s AS T)` with `IN`/`BETWEEN`, ANSI-off `CAST('abc' AS …)`): unchanged, still refused.
- **Verifier class (c) line 2 — `CAST(… AS BINARY)` and `encode(…)` into `BINARY` (13 attack cells):** Spark stores,
  RePark refuses (`REFUSED-WHERE-SPARK-ANSWERS`, unchanged vs `75bd9c13`, outside this unit).
- **Verifier class (c) line 3 — `SET d = t.i` under an alias (`table_when_aliased`):** both refuse, but RePark gives a
  schema error (`No field named t.i`) where Spark gives `UNRESOLVED_COLUMN.WITH_SUGGESTION` (unchanged vs `75bd9c13`,
  outside this unit; class (c) line 1, `UPDATE t AS a SET t.p = 9`, is **closed** by delta 1).
- **Pre-existing out-of-scope observations (head = main = #1485):** struct-field text into `DECIMAL` (`SET st.dc = '5'`
  / `st.dc = s`, EXPERIMENTAL struct writes); `insert_gate::TEXT_FUNCTIONS` omitting `current_database()`,
  `current_schema()`, and `format_string(...)` for `DECIMAL` targets (probe succeeds; non-`DECIMAL` targets refuse
  `CANNOT_SAFELY_CAST`); branch write-ref target `UPDATE ice.db.t.branch_b1 SET dc = '5'` (outside flat v2 label);
  `WHERE ice.db.t.id = 1` under an alias (`predicate_dml` rewrites full table refs in `WHERE`, not `SET`).

### Second verifier FAIL (F1) and round 3 (2026-12-05)

The second fresh verifier failed delta 1 of PR #1486 (`2a4b1d363`, package `d042e190`) on 2026-12-04 with one class (a)
finding (**F1**): a copy-on-write `UPDATE` whose source is a `TIMESTAMP` difference
(`UPDATE ice.db.t SET big = ts - TIMESTAMP'2024-01-01 00:00:00' WHERE id = 1`) stored `97445000000` (and
`97445000000.0` into `DOUBLE`), in both ANSI modes and under an alias. Spark 4.1.2 refuses with
`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` (`"INTERVAL DAY TO SECOND"` to `"BIGINT"`/`"DOUBLE"`), and main
refused (`type_coercion`). #1485 casts the new batch to the column types, and `spark_update_type_name` in
`crates/repark-iceberg/src/write/update_cast.rs` had no arm for `Duration`, `Interval`, `Time32`/`Time64` or `List`, so
`store_type_name` returned `None` and the `UPDATE` gate let the value through. (Delta 1's facade total of 51,265 in
the PR body was also pre-delta-1-pin; after adding its 4 new pytest cases the same five directory groups hold 51,269.)

**The owner's words (2026-12-05, verbatim, items 1 and 2):**

> 1. G9-003: option 1, widened. Round 3 in #1486 makes the UPDATE store check refuse any source type it cannot name
>    (intervals, TIME, arrays). Third file crates/repark-iceberg/src/write/update_cast.rs, up to 40 product lines; halt
>    above that.
> 2. Bar: Fable's 351 cells against main. The 30 moved cells return to a refusal; TIME into STRING stays stored; no
>    INSERT or MERGE cell moves; all earlier bars stand. Cells off Spark on main too are cards, not failures.

**What round 3 changed (`3d1c19c98`, `94ecce308`, package `pkg-round3-94ecce30`, `release-fast`):**

- Product diff vs `2a4b1d363`: **+40 / -9 lines** (cap 40) across `crates/repark-iceberg/src/write/update_cast.rs`
  (+33/-4) and `crates/repark-spark/src/update_cast.rs` (+7/-5). Combined product diff vs #1485 (`23771a120`):
  **3 files, +140 / -42 lines** (`repark-spark/src/update_cast.rs` +92/-31,
  `repark-spark/src/merge/nested_assign.rs` +15/-7, `repark-iceberg/src/write/update_cast.rs` +33/-4).
- Added `pub fn unnamed_update_message` in `crates/repark-iceberg/src/write/update_cast.rs` backed by a `strict: bool`
  parameter on private `leaf_cast_message`. All existing shared public functions (`incompatible_update_message`,
  `incompatible_store_message`, `incompatible_paired_update_message`, `incompatible_paired_store_message`,
  `incompatible_paired_message`, `incompatible_nested_message`, `unassignable_leaf_message`,
  `refuse_unassignable_leaves`) keep `strict = false` unchanged, so no `INSERT`, `VALUES`, `MERGE`, or native
  `repark-sql` caller is reached (`void_store.rs`, `ntz_store.rs`, `negated_null_store.rs`, `void_type.rs`,
  `void_type/ltz_values_store.rs`, `void_type/source_leaves.rs`, `merge/nested_assign.rs`, `merge/insert.rs`,
  `store_overflow.rs`, `struct_pairing.rs`, `repark-sql/src/update_cast.rs`).
- **Only reached caller:** `crates/repark-spark/src/update_cast.rs::refuse_incompatible_update_cast` (Spark SQL
  `UPDATE`, called before the copy-on-write / merge-on-read split). When `incompatible_paired_store_message` returns
  `None`, it falls back to `unnamed_update_message`. Under `strict = true`:
  - `Duration(_)` and `Interval(DayTime)` name `"INTERVAL DAY TO SECOND"`, `Interval(YearMonth)` names
    `"INTERVAL YEAR TO MONTH"`, `Interval(MonthDayNano)` names `"INTERVAL"`, `Time32(_)`/`Time64(_)` name `"TIME(6)"`,
    and other unnamed types fall back to `spark_leaf_type_name` (handling `ARRAY<...>`) or `without_field_metadata`.
  - `Time32(_)`/`Time64(_)` into `Utf8`/`LargeUtf8`/`Utf8View`/`Time32(_)`/`Time64(_)` stays allowed (`TIME` into
    `STRING` stores `00:00:05` / `00:00:05.123456`, matching Spark 4.1.2).
  - Named-to-named leaf pairs (`store_type_name(from, true).is_some() && store_type_name(to, true).is_some()`,
    `94ecce308`) are skipped so pre-existing `ARRAY<STRING> -> ARRAY<TIMESTAMP>` (WRITE-SPINE-1 D10 door record) stays
    unchanged.
- **Unnamed Arrow `DataType` variants** (17 of 41 in `arrow-schema` 59.2.0 outside `spark_update_type_name` / `Decimal*`
  / `Dictionary` / named-leaf `Struct` and `Map`): `Duration`, `Interval`, `Time32`, `Time64`, `List`, `LargeList`,
  `ListView`, `LargeListView`, `FixedSizeList`, `UInt8`, `UInt16`, `UInt32`, `UInt64`, `Float16`, `FixedSizeBinary`,
  `Union`, `RunEndEncoded` (plus `Struct`/`Map` containing any unnamed leaf).

**Counts on round 3 package `pkg-round3-94ecce30`** (Spark 4.1.2 + Iceberg 1.11.0;
[evidence/update/counts.json](../../../wo/store-string-assign-1/evidence/update/counts.json)):

- **Bar R — Fable's 351 cells (vs main `13a92649` and delta 1 `d042e190`):**

| file | cells | main (R/X/A/W/E) | #1485 & delta 1 (R/X/A/W/E) | round 3 (R/X/A/W/E) |
|---|---:|---|---|---|
| `probe_c` | 279 | 244 / 16 / 14 / 5 / 0 | 230 / 8 / 28 / 12 / 1 | **250 / 18 / 8 / 2 / 1** |
| `probe_d` | 72 | 50 / 11 / 8 / 2 / 1 | 44 / 8 / 14 / 5 / 1 | **56 / 13 / 2 / 0 / 1** |
| total | 351 | 294 / 27 / 22 / 7 / 1 | 274 / 16 / 42 / 17 / 2 | **306 / 31 / 10 / 2 / 2** |

  - All 30 copy-on-write cells from `moved-main-to-delta1.txt` return to refusal: **20 `R A -> R`**, **10 `X W -> X`**.
  - `copy upd_time_s` stays `E` (`X E` vs main); `merg upd_time_s` stays `E` (`E E` vs main).
  - `ins_*` (45 cells) and `mrg_*` (42 cells): **0 diffs** vs both main and delta 1.
  - Because `refuse_incompatible_update_cast` runs unconditionally before the CoW/MoR split, merge-on-read `UPDATE`
    also gains the check (`moved.py` vs main: `{('upd', 'X', 'E'): 1, ('upd', 'W', 'X'): 5, ('upd', 'A', 'R'): 12}`):
    **12 MoR `A -> R` onto Spark** (`upd_tsdiff_{big,x}`, `upd_tsdiff1s_{i,big,x,dc}`, `upd_time_big`, `upd_arrint_s`,
    `upd_arrstr_s`, `upd_mkdt_{i,big}`, `upd_mkiv_s`) and **5 MoR `W -> X`** (off-Spark wrong string replaced by
    off-Spark refusal: `upd_tsdiff_s`, `upd_tsdiff1s_s`, `upd_ivsec_s`, `upd_mkdt_s`, `upd_ivday_s`). **0 of the 351
    moved off Spark** (the third verifier's zero-row and `NULL` cells did: see the third FAIL below).
    Vs delta 1: 47 class changes (`copy`: 20 `A->R`, 10 `W->X`; `merg`: 12 `A->R`, 5 `W->X`).
- **Bar F — F1 reproducers (`rp_iv.py` + 20-cell matrix across ANSI on/off × CoW/MoR × plain/alias):** all 16
  `ts - TIMESTAMP'2024-01-01 00:00:00'` cells (8 CoW **and** 8 MoR, plain and alias, ANSI on and off) refuse with
  `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` (`"INTERVAL DAY TO SECOND"`) and leave rows unchanged; all 4
  `SET i = d - DATE'2024-01-01'` cells store `1` as on main (typed as `BIGINT`).
- **Bars 0–4, 8, 9 (0 class diffs vs delta 1 on every corpus):** verifier attack 517 (`439 BR, 65 EQ, 13 RWSA, 0 ACC,
  0 WROTE, 0 SILENT`), visible grid 1,116 (`738 BR, 306 EQ, 72 RWSA, 0 ACC, 0 SILENT`), `MERGE` controls 108 (`54 EQ,
  54 BR`), `dmlstruct` 4,398 (`ansi=false` 1,894 `EQ`/32 `BR`/7 `ACC`/266 `RWSA`; `ansi=true` 1,865 `EQ`/34 `BR`/36
  `ACC`/264 `RWSA`), `cexpr` 4,856 (958 onto vs grid main, 0 off vs #1485), `dmlsubq` 3,435 (`1,662 EQ, 1,606 RWSA, 155
  BR, 12 ACC`), `szgrid` 4,584 / 4,080 read-back (`3,780 EQ, 330 BR, 242 ACC, 40 RWSA, 192 SILENT`, 560 onto vs grid
  main, 0 off), `ntzdel` 1,804 (`1,764 EQ, 40 SILENT`, 884 onto vs grid main, 0 off), #1485 grid 393 (`377 EQ, 7 BR, 9
  RWSA, 0 UNMATCHED-CHANGED`), #1458 insert corpora 2,116 (0 moved vs #1485, delta 1, and main), workload replay 2,510
  (0 moved vs main and delta 1), owner's 224 cells (`178 BR, 44 EQ, 2 RWSA, 0 ACC`).
- **Bar 5 — Facade (`--timeout=900`, 5 disjoint slices):** PASS — **51,269 cases** pre-round-3-pins (`50,271 passed, 823
  skipped, 171 xfailed, 4 failed` = 4/4 allow-listed, 0 timing flakes, wall sum 1,240 s: `writes` 11,644,
  `dataframe/fixtures/functions/iceberg/io/ml` 12,872, `parity/perf/resolution/session` 4,986, `sql` 11,282,
  `timestamps/types` 10,485); after adding round 3's 2 new parametrized pin cases (`test_store_string_assign_1_update.py`
  **40/40 passed**, 9 s), suite total is **51,271 cases**.
- **Bar 6 — Spark-door scoreboard (51 lanes, 17,264 definitions, 16,645 comparable, batch sizes 192 and 97, 0 flaky,
  controls ok):** 9,238 `EQUAL` (55.50%: ANSI on 4,524, off 4,714); 0 moved on, 0 moved off, 0 changed unlike, 0
  uncounted vs #1485 and delta 1.
- **Bar 7 — Cost (1M rows, v2, `release-fast`, exclusive hold `2026-12-05T03:22:03Z..03:23:00Z`, 6 alt. rounds/side,
  bar 1.15×, max `1.040×`, identical post-`UPDATE` sums):** CoW `one_row` 0.2019 s → 0.2032 s (1.006×), `ten_pct`
  0.2499 s → 0.2574 s (1.030×); MoR `one_row` 0.1652 s → 0.1649 s (0.998×), `ten_pct` 0.2851 s → 0.2964 s (1.040×).
- **Pins and mutants** ([evidence/update/mutants.json](../../../wo/store-string-assign-1/evidence/update/mutants.json)):
  **440 Spark-measured facade cells** across **40 pytest cases** (380 prior + 60 new CoW round-3 cells across both ANSI
  modes: `interval_into_numeric` 44 + `array_and_time` 16; `delta1` `d042e190` fails 56/60, `main` `13a92649` fails
  60/60, `94ecce30` fails 0/440) + **3 new Rust tests** (2 in `repark-iceberg::write::update_cast::tests`, 10/10 pass;
  1 in `repark-spark::tests::update_cast`, 16/16 pass). Mutants **M1–M8** all killed (M1: 3 red, M2: 5 red, M3: 1 red,
  M4: 2 red, M5: 1 red, M6: 1 red, M7: 1 red, M8: 2 red across both crates; tree restored after each).

**Open card lines after round 3 (off Spark on main too, except the six cells of the third FAIL below):**

- **Interval (and `INSERT`/`MERGE` `TIME`) into `STRING` refused where Spark stores (31 `X` cells in Fable's 351):**
  13 CoW `upd` (`upd_tsdiff_s`, `upd_tsdiff1s_s`, `upd_ivday_s`, `upd_ivyear_s`, `upd_ivsec_s`, `upd_ivym_s`,
  `upd_mkdt_s`, `upd_mkym_s`, `upd_alias_s`, `upd_case_s`, `upd_coalesce_s`, `upd_neg_s`, `upd_subq_s`), 5 MoR `upd`
  (`upd_tsdiff_s`, `upd_tsdiff1s_s`, `upd_ivsec_s`, `upd_mkdt_s`, `upd_ivday_s`, moved from wrong stored string `W` to
  refusal `X`), 6 CoW `ins` (`ins_ivsec_s`, `ins_tsdiff1s_s`, `ins_tsdiff_s`, `ins_ivday_s`, `ins_mkdt_s`,
  `ins_time_s`), 5 CoW `mrg` (`mrg_tsdiff1s_s`, `mrg_tsdiff_s`, `mrg_ivday_s`, `mrg_mkdt_s`, `mrg_time_s`), and 2 MoR
  `mrg` (`mrg_tsdiff1s_s`, `mrg_tsdiff_s`). Note: `ts - TIMESTAMP'...'`, `make_dt_interval`, `make_interval`, `TIME`
  into numeric, and array into `STRING` on **merge-on-read `UPDATE`** (12 cells) are **closed** (`A -> R`) by the
  shared mode-blind `UPDATE` store gate; only `DATE` minus `DATE` below still stores an interval difference into a
  numeric column on merge-on-read (and copy-on-write).
- **`DATE` minus `DATE` (`d - DATE'2024-01-01'`, 10 `upd_datediff` cells across CoW and MoR: 8 `A`, 2 `W`, plus Bar F's
  `SET i = d - DATE'...'`):** typed as `BIGINT`, so the day count stores where Spark refuses `"INTERVAL DAY"` — **filed
  separately for the owner's rating**.
- **Array `INSERT` into `STRING` (`ins_arrint_s`, `ins_arrstr_s`, 2 `A` cells):** stores where Spark refuses — **filed
  separately for the owner's rating**.
- **Second verifier's class (c) lines 2 to 5 (head = main = #1485):**
  - (2) text into `DECIMAL` through `get_json_object`, `array(s)[0]`, `map('k', s)['k']`, and `format_string('%s', s)`;
  - (3) branch write-ref target `UPDATE ice.db.t.branch_b1 SET dc = s` storing on merge-on-read;
  - (4) full table name in `WHERE` under an alias (`UPDATE ice.db.t AS a SET x = 9 WHERE ice.db.t.id = 1`);
  - (5) text literal into a `DECIMAL` struct field (`SET st.q = '5'`).
- **Pre-existing struct-field unnamed-source `UPDATE` (head = main, shared `merge/nested_assign.rs`):** `SET st.big =
  ts - TIMESTAMP'...'`, `SET st.s = array(1, 2)`, and `SET st.big = TIME'00:00:05'` stay untouched (`MERGE` shares
  `nested_assign.rs`), as does `ARRAY<STRING> -> ARRAY<TIMESTAMP>` (WRITE-SPINE-1 F6/D10).

### Third verifier FAIL (F1): an interval into `STRING` is refused when nothing would be stored (2026-12-05)

The third fresh verifier failed round 3 (head `2c62242e9`, product `94ecce308`) with one class (a) finding. Every
bar above held: Bar R on the 351 cells, Bar F, every earlier corpus, the facade, cost, the pins and all 8 mutants.

**The six cells.** The round-3 rule refuses by source type at plan time. Spark stores an ANSI interval into `STRING`,
so these `UPDATE`s answer on Spark and are refused on the head with `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`
(`"INTERVAL"` to `"STRING"`), in both write modes:

| cell | Spark 4.1.2 | main | #1485 | head |
|---|---|---|---|---|
| `SET s = INTERVAL '1' DAY WHERE id = 99` (no row matches) | ok, table unchanged | equal, both modes | equal | refused |
| `SET s = CASE WHEN id = 5 THEN INTERVAL '1' DAY END WHERE id = 1` | ok, `s` is `NULL` | copy-on-write refused (`type_coercion`), merge-on-read equal | equal | refused |
| `SET s = ts - TIMESTAMP'2024-01-01 00:00:00' WHERE id = 3` (`ts` is `NULL`) | ok | copy-on-write refused (`type_coercion`), merge-on-read equal | equal | refused |

That is 6 cells off Spark against #1485 and 4 against main. All six move toward refusal: unselected rows are exact
and nothing is stored that Spark refuses. The workload replay holds no `UPDATE` with an interval source. Under the
owner's rule 3 of 2026-12-01 (outside the label a moved cell is a card line, unless a refusal becomes a stored value
Spark does not store) they are recorded here as card lines.

**Why a type check cannot do better.** RePark carries no Spark interval types. DataFusion's SQL planner drops the
unit of an interval literal, so `INTERVAL '1' DAY` (an ANSI interval, which Spark stores into `STRING` as
`INTERVAL '1' DAY`) and `make_interval(0, 0, 0, 1)` (a calendar interval, which Spark refuses) both reach the check
as Arrow `Interval(MonthDayNano)`. When a row does match, #1485 stores `1 days`: the write casts the new batch to
the column types with Arrow's own cast, and Arrow's interval text is not Spark's. So on this type the choices are a
refusal or a wrong string. Storing Spark's text needs the interval's start and end
fields kept through planning, which is its own unit. The unit loss is recorded debt: FNP-11B-TYPEOF-INTERVAL-1,
FNP-11B-YM-AVG-1 (ruling R-17a-16) and FNP-11B-BL14-1 in `docs/spark-sql-iceberg-parity.md`.

**Card lines the third verifier adds (head = main unless said):**

- **The six cells above:** an interval-typed source into `STRING` is refused where Spark answers, when no row matches
  or the value is `NULL` (main: 2 of the 6 refused on copy-on-write; #1485: all 6 equal).
- **Interval leaves:** `SET sts = named_struct('a', INTERVAL '1' DAY, 'b', 'x')` into `STRUCT<a: STRING, b: STRING>`
  and `SET arrs = array(INTERVAL '1' DAY)` into `ARRAY<STRING>` are refused on the head. Spark stores both; main and
  #1485 stored a wrong value (main refused the array on copy-on-write).
- **Refusal text names DataFusion's types.** Of the verifier's 102 new head refusals that Spark also refuses with
  `CANNOT_SAFELY_CAST`, 43 match Spark's text and 59 differ only in the type name: `INTERVAL '1' DAY` reads
  `"INTERVAL"` (Spark: `"INTERVAL DAY"`, `"INTERVAL DAY TO HOUR"`, `"INTERVAL SECOND"`), `array(1, 2)` reads
  `"ARRAY<BIGINT>"` (Spark: `"ARRAY<INT>"`) and `array(array(1))` reads `"ARRAY<ARRAY<BIGINT>>"`. The check's probe
  (`plan_probe` in `crates/repark-spark/src/update_cast.rs`) plans the source without the Spark door's analyzer pass,
  so a whole-number literal keeps DataFusion's `BIGINT`.

### Lines measured again for the record (2026-12-06)

The third verdict and #1485's verdict named more lines than the lists above hold. The verdict files were not kept,
so each line was measured again before it was written here: Spark 4.1.2 against the v1.5.9 product, ANSI on, Iceberg
format v2. All are head = main. Each is a refusal where Spark answers, and the table is left as it was.

- **`aes_encrypt` is unresolved** (`UNRESOLVED_ROUTINE`), in a `SELECT` and as an `UPDATE` source into `BINARY`.
  Spark answers. The family is FNP-14 in
  [spark-function-parity.md](../../../../docs/design/spark-function-parity.md), which is not built.
- **`array_size` is unresolved in SQL** (`UNRESOLVED_ROUTINE`), in a `SELECT` and as an `UPDATE` source. Spark
  answers `2` for `array_size(array(1, 2))`. The DataFrame function `F.array_size` exists; the SQL name does not.
- **`CAST(NULL AS INTERVAL DAY)` does not parse** (`Expected: ), found: DAY`). Spark answers `NULL`, and an `UPDATE`
  stores `NULL` into `STRING`. The same parse gap is FNP-11B-NULL-AVG-1 in `docs/spark-sql-iceberg-parity.md`.
- **`INTERVAL '1-2' YEAR TO MONTH` is refused** ("Unsupported Interval Expression with last_field Some(Month)").
  Spark answers, and an `UPDATE` stores the text `INTERVAL '1-2' YEAR TO MONTH` into `STRING`.
- **A NaN or infinite `DOUBLE` into `DECIMAL(10,2)`** is refused with Arrow's overflow text, through
  `INSERT ... VALUES`, `INSERT ... SELECT` and `UPDATE`. Spark stores `NULL`. The cast is
  [CAST-INFINITY-TO-DECIMAL-NULL-1](../cast-infinity-to-decimal-null-1-card-2026-11-02.md), which now names the
  write path.
- **Not reproduced.** #1485's verdict also named a `TIMESTAMP_NTZ` string `INSERT` in a New York session (stored one
  hour late) and the string `'9999-12-31 23:59:59.999999'`. On the v1.5.9 product,
  `INSERT ... VALUES (2, '2024-03-10 02:30:00')` and `VALUES (2, '9999-12-31 23:59:59.999999')` into a
  `TIMESTAMP_NTZ` column equal Spark in a UTC and in a New York session. The verdict's own statements were not
  kept, so these two lines stay unfiled. The known gap-wall class is
  [NTZ-CAST-DST-GAP-1](../cards-2026-11-19/ntz-cast-dst-gap-1-card-2026-11-19.md).
