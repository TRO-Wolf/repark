# SPARK-DOOR-FIRST-AGGREGATE-1 — `first(v)` is unresolved in the Spark door's SQL, `first_value(v, true)` is an arity error, and `F.first_value` is named `first(v)`

**Rating: proposed S2 (the review's rating for O3; proposed for the orchestrator, not yet rated by the owner).**
Refusals of common aggregates Spark answers, and a column name unlike Spark's.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`). **Found by:** the review of #1745 at
`b2880fcad`, finding O3 (`review/1745-b2880fcad.md` in the orchestrator's plan folder; it found no register entry),
carried as a card owed by unit WD6 (`handback/wd6.md`, section 11, item 2). **Measured:** on 2026-12-31 by the
records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A view `fv` of `(id, v)` = `(1, NULL), (2, 5), (3, 7)`, each statement `SELECT <aggregate> FROM (SELECT * FROM fv ORDER
BY id)`, on 2026-12-31:

| aggregate | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `first(v)` | `NULL` | `[UNRESOLVED_ROUTINE] Cannot resolve routine first on search path …` |
| `first(v, true)` | `5` | the same refusal |
| `first(v) IGNORE NULLS` | `5` | the same refusal |
| `first(v) FILTER (WHERE id > 1)` | `5` | the same refusal |
| `first_value(v, true)` | `5` | `Error during planning: The function 'first_value' expected 1 arguments but received 2.` |
| `first_value(v)` | `NULL` | `NULL` |
| the column name of `frame.select(F.first_value("v"))` | `first_value(v)` | `first(v)` |

The answers of an unordered `first` depend on the order rows arrive; the cells are about resolution and arity.

## Repair

Register `first` (with its `ignoreNulls` argument, `IGNORE NULLS` and FILTER) and the two-argument `first_value` on
the Spark door's SQL, and name `F.first_value` as Spark does. Proof: the table above equal to Spark's.

Up: [map.md](map.md).
