# Card STORE-STRING-ASSIGN-1: a `VALUES` string is stored where Spark refuses

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's word of 2026-11-29, verbatim: "Whether this is already on a card: main stores `INSERT INTO t VALUES (9, '2024-06-15')` into a DATE column where Spark refuses with CANNOT_SAFELY_CAST. If it is not, card it and ask me the rating."

**Status:** rated and filed 2026-11-29, not dispatched.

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
