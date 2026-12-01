# Card VALUES-POSITION-CAST-1: an inline `VALUES` list inside `INSERT ... SELECT` is cast to the target's column types by position and stores wrong values

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-29.

**Status:** filed 2026-11-29, not dispatched.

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
