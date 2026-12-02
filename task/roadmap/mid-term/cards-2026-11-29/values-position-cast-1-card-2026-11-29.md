# Card VALUES-POSITION-CAST-1: an inline `VALUES` list inside `INSERT ... SELECT` is cast to the target's column types by position and stores wrong values

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29.

**Status:** delta 2, the last, built 2026-12-01 and delta 1 built 2026-12-01 (both on STORE-STRING-ASSIGN-1's card); built 2026-11-30 in one unit with [STORE-STRING-ASSIGN-1](store-string-assign-1-card-2026-11-29.md) (seat A′, G1 widened; the build and its guards are on that card). Filed 2026-11-29.

**Rating:** S1, label-blocking (the owner, 2026-11-29). The owner's words, verbatim (item 4a):

> An inline VALUES list inside INSERT ... SELECT is cast to the target's column types by position and stores wrong values. One unit with STORE-STRING-ASSIGN-1; its step 0 picks the seat. It runs after the date PRs and before GSET-EMPTY-1.

**Unit:** one unit with [STORE-STRING-ASSIGN-1](store-string-assign-1-card-2026-11-29.md); step 0 picks the seat. It runs after the date PRs (#1448, #1449) and before [GSET-EMPTY-1](gset-empty-1-card-2026-11-29.md).

**PR #1449:** PR #1449's delta 2 keeps main's cast in every `VALUES` node under an insert, and if its last-round verifier finds a wrong store, #1449 parks until this unit merges (owner, 2026-11-29).

## Wrong values

Measured 2026-11-29 on main `5f060597f` (its product tree equals `3f5cab6b2`'s), Spark 4.1.2 with Iceberg 1.11.0, New York session. The source `src` holds `(1, 1.7), (2, 2.0), (3, 1.0)`. The target is `(id INT, c DOUBLE)` unless named.

| cell | Spark | main |
|---|---|---|
| `INSERT INTO t SELECT id, c FROM VALUES (1.7D, 9) AS v(c, id)` | `(9, 1.7)` | `(9, 1.0)` |
| same with `1.7` (a decimal literal) | `(9, 1.7)` | `(9, 1.0)` |
| `INSERT INTO t SELECT k, x * 2 FROM VALUES (1.7D, 9) AS v(x, k)` | `(9, 3.4)` | `(9, 2.0)` |
| `INSERT INTO t SELECT s.id, s.c FROM src s JOIN (VALUES (1.7D, 1)) AS v(x, k) ON s.c = v.x` | `(1, 1.7)` | `(3, 1.0)` |
| `INSERT INTO t SELECT id, c FROM src WHERE c IN (SELECT x FROM VALUES (1.7D, 0) AS v(x, k))` | `(1, 1.7)` | `(3, 1.0)` |
| `INSERT INTO t SELECT id, c FROM VALUES (9, 1.7D) AS v(id, c)` (columns in target order; control) | `(9, 1.7)` | `(9, 1.7)` |

## Refusals where Spark stores

Not wrong values; listed as seen. Main refuses and Spark stores:

- a `VALUES` list with three columns, or one column under a two-column target (`Inconsistent data length across values list`);
- `WHERE c IN (SELECT x FROM VALUES (1.7D) AS v(x))`;
- `(id INT, c STRING)` from `VALUES ('7', 9) AS v(c, id)`;
- `(id INT, c DATE)` from `SELECT k, CAST(x AS DATE) FROM VALUES (TIMESTAMP'2024-06-15 23:30:00', 9) AS v(x, k)`;
- `(id INT, c STRING)` from `SELECT length(a), b FROM VALUES ('abc', 'def') AS v(a, b)`.

Step 0 confirms the cause.

## Named exception: `IN (VALUES …)` (S3, 2026-12-01)

`INSERT INTO t SELECT id, n FROM src WHERE id IN (VALUES ('1'), ('2'))`: Spark refuses it with `UNRESOLVED_ROUTINE`,
because its grammar reads `VALUES(…)` as a function call; main refuses it with `Inconsistent data length`, this
card's defect; PR #1458's seat stores the two rows the SQL means. Six cells of the #1458 verifier's attack corpus
(`sp_in_text_key` in six sessions: New York with ANSI on and off, UTC, Tokyo, and New York and Tokyo built with
`TIMESTAMP_NTZ`), measured 2026-12-01 on the head `d8090840d`, main `9a01c613e` and Spark 4.1.2 with Iceberg
1.11.0. Rated S3 and kept as a named exception with no code, by the owner (2026-12-01): "F6 is a named exception
with an S3 card line and no code."

## Not measured

The DataFrame writers, `MERGE` and `UPDATE`, and the target types beyond the probe's `DOUBLE`, `STRING`, `DATE` and `INT` targets.

## Built (2026-11-30)

The seat plans a non-overwrite `INSERT INTO` source that holds a `VALUES` from the source alone, so no `VALUES` takes
the target's types by position; DataFusion's `insert_to_plan` typing stays only where G1–G4 keep it (see
STORE-STRING-ASSIGN-1's card). Measured against main `9a01c613e` on Spark 4.1.2, every RePark table read back on
Spark, step 0's grid (9,086 cells): 1,622 cells moved onto Spark, 0 off. Of them, 148 were main's wrong values and
1,062 main's refusals where Spark stores:

| shape (both ANSI modes, New York and UTC) | main's wrong value → Spark's | main's refusal → Spark's store |
|---|---:|---:|
| swapped `VALUES` (`swap`, `cte`, `group`, `order_swap`, `limit_swap`, `collist_rev_swap`) | 84 | 300 |
| a swapped `VALUES` under a join or a scalar subquery (`join_swap`, `collist_join`, `collist_rev_join`, `scalar_sub`) | 56 | 184 |
| a `VALUES` arm of a `UNION ALL` (`union_arm`) | 8 | 50 |
| `IN` / `EXISTS` over a `VALUES` | 0 | 204 |
| three columns, or one column under a two-column target (`Inconsistent data length`) | 0 | 276 |
| other in-order shapes | 0 | 48 |

Every wrong-value cell of the card's table answers Spark's row on the head (`(9, 1.7)`, `(9, 3.4)`, `(1, 1.7)`).

## What stays as main (card lines)

- **G1:** a swapped `VALUES` whose cell is an expression keeps the positional cast: `coalesce(<typed>, NULL)` 24,
  `CAST(<expression> AS <type>)` 24, `CASE`/`nvl`/`if`/`coalesce` mixing text and the multi-row `mswap` shapes of
  the new rows (counted on STORE-STRING-ASSIGN-1's card).
- **G4:** a text `VALUES` arm beside a typed table arm (`union_arm`, `union_tab`): 124 grid cells keep main's plan,
  39 unlike Spark, the same 39 as main.
- **Outside this card:** `MERGE`/`UPDATE`/`DELETE` with a `VALUES` subquery refuse (246 grid cells), `INSERT
  OVERWRITE` is not affected (it never takes the positional cast).

## Delta 1 (2026-12-01)

The owner's words of 2026-12-01, the new keys and the full tables are on STORE-STRING-ASSIGN-1's card. Head
`9f9c29722` against main `2e9623e30`: step 0's grid 1560 onto, 0 off (build 2: 1,622); the widened
G4 gives back 62 grid cells (`union_arm`: an `INT` table arm beside a `BIGINT` `VALUES` arm), each answered as main
answers it. A swapped `VALUES` holding a timestamp constant in a session built `TIMESTAMP_NTZ` keeps main's
positional cast (G1-ntz).

## Delta 2, the last (2026-12-01)

The owner's words of 2026-12-01 (Q1), the three widened declines and the full tables are on STORE-STRING-ASSIGN-1's
card. Head `6b1108cb8` against main `cb4a87839`: step 0's grid 1,560 onto and 0 off, as delta 1; the re-check's
attack corpus (grid 4) 0 off outside the run-time NTZ class, with F-A, F-B and F-C closed. A swapped `VALUES` feeding
a nested column whose leaf type differs from the target's (`SELECT k, array(x) FROM VALUES (5, 9) AS v(x, k)` into
`ARRAY<INT>`, a `BIGINT` leaf) now keeps main's positional cast and refuses where Spark stores: 56 grid 4 cells given
back under G3, card lines.
