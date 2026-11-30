# Card IN-SUBQUERY-DATE-STRING-1: with ANSI off, a `DATE` column `IN` a string subquery compares dates, where Spark compares texts

**Date:** 2026-11-30. **Filed by:** the records clerk (`claude-haiku-5-5`), under the owner's twin rule of 2026-11-29, clause (d), verbatim: "The twin's wrong answer is on a card before merge, S1 if it is a silent wrong write."

**Status:** filed, not dispatched.

**Severity: S1** by clause (d): the twin's wrong answer is a silent wrong write. **Not label-blocking** (the owner, 2026-11-30), verbatim: "IN-SUBQUERY-DATE-STRING-1 is not label-blocking: it is ANSI off only. It stays S1."

## The divergence

With `spark.sql.ansi.enabled` false, Spark 4.1.2 widens a `DATE` column and a `STRING` subquery column to `STRING` for `IN (SELECT …)` and compares the texts. Main coerces the subquery column to `DATE` and compares days. A text whose date is the column's day but whose text differs (`'2024-06-15 00:00:00'` against `2024-06-15`) matches on main and not on Spark. With ANSI on, Spark compares days, and main equals Spark.

## Measured

Measured 2026-11-30 on main `1cd3bbb4c` and Spark 4.1.2 with Iceberg 1.11.0, ANSI off, session zones New York and UTC alike, read back on Spark. `src (id INT, d DATE)` holds `(1, 2024-01-01), (2, 2024-06-15)`; `strs (s STRING)` holds one text; each target `t (id INT, d DATE)` is seeded with `(7, 2020-01-01)`. The text in the cells below is `'2024-06-15 00:00:00'`.

| cell | Spark | main |
|---|---|---|
| `SELECT id FROM src WHERE d IN (SELECT s FROM strs)` | `[]` | `[2]` |
| same, with `IN (SELECT x FROM VALUES ('2024-06-15 00:00:00') AS v(x))` | `[]` | `[2]` |
| `INSERT INTO t SELECT id, d FROM src WHERE d IN (SELECT s FROM strs)` | `(7, 2020-01-01)` | `(2, 2024-06-15), (7, 2020-01-01)` |
| `INSERT OVERWRITE t SELECT id, d FROM src WHERE d IN (SELECT s FROM strs)` | `[]` | `(2, 2024-06-15)` |
| same, with `IN (SELECT x FROM VALUES ('2024-06-15 00:00:00') AS v(x))` | `[]` | `(2, 2024-06-15)` |

The `INSERT` rows show the target `t` read back. With the text `'2024-06-15'` every engine matches row 2. With ANSI on, the table above matches row 2 on Spark too, so main equals Spark there.

`INSERT INTO … IN (SELECT x FROM VALUES ('…') AS v(x))` refuses on main where Spark stores. That is the family of VALUES-POSITION-CAST-1, a refusal, and not this card.

## Where it was seen

The delta 2 builder of DATE-STRING-PARSE-1 (#1449) found it, and the orchestrator reproduced it. On #1449's head, the text `'2024-06-15 12:34'` (which main refuses to parse) gives exactly main's answer for `'2024-06-15 00:00:00'`, in every cell above. Under the owner's twin rule (clauses a to c met), those cells are card lines on #1449, and this card holds the twin's wrong answer.

## Not measured

`NOT IN`, `EXISTS`, `IN` lists of literals, `TIMESTAMP` columns, `MERGE`, `UPDATE`, `DELETE`.
