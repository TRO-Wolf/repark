# STRUCT-MINMAX-NULL-ORDER-1 — `min` and `max` over a struct or an array order a NULL inside it as the largest value

**Rating: S1 (owner, 2026-12-18).** A wrong answer with no error, on today's route; a write stores it.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, in three batches of a read-only `claude-haiku-5-5` run and once by the orchestrator, on Spark
4.1.2 with Iceberg 1.11.0.

**Status:** filed, not dispatched.

## Finding

Spark orders a NULL field as the smallest value when it compares structs or arrays for `min` and `max`. RePark
orders it as the largest.

| Table | Statement | Spark 4.1.2 | RePark |
|---|---|---|---|
| `t(y STRUCT<f1: INT>)` holding `{NULL}` and `{0}` | `SELECT max(y).f1, min(y).f1 FROM t` | `0`, `NULL` | `NULL`, `NULL` |
| `t(y STRUCT<f1: INT, f2: STRING>)` holding `{NULL, 'q'}` and `{1, 'a'}` | `SELECT max(y).f2, min(y).f2 FROM t` | `a`, `q` | `q`, `a` |
| `t(a ARRAY<INT>)` holding `[NULL]` and `[0]` | `SELECT max(a), min(a) FROM t` | `[0]`, `[null]` | `[null]`, `[0]` |

`INSERT INTO t2 SELECT max(y).f1 FROM t` over the first table stores NULL where Spark stores 0. The SQL
comparisons `<` and `>` on the same structs agree with Spark.

Up: [map.md](map.md).
