# Card STORE-STRING-ASSIGN-1: a `VALUES` string is stored where Spark refuses

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's word of 2026-11-29, verbatim: "Whether this is already on a card: main stores `INSERT INTO t VALUES (9, '2024-06-15')` into a DATE column where Spark refuses with CANNOT_SAFELY_CAST. If it is not, card it and ask me the rating."

**Status:** built 2026-11-30 with [VALUES-POSITION-CAST-1](values-position-cast-1-card-2026-11-29.md), seat A′ with G1 widened and the gate-first line dropped (the owner, 2026-11-30: "widen G1 and drop the gate-first line from this PR; fence 220"). Rated and filed 2026-11-29. The `DOUBLE`/`FLOAT` text gate is its own unit under this card (below).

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

