# JOIN-ALIAS-NESTED-PATH-CAPTURE-1 — a struct column is captured by a join alias outside a subquery

**Rating: S0 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-18 by the reviewer of unit CONT1 (`claude-opus-5-5`), on Spark
4.1.2 with Iceberg 1.11.0, on the product of main `f00825b63` (v1.5.12) and on #1625's head. Spark read the
stored table.

**Status:** Contained on main by [#1630](https://github.com/TRO-Wolf/repark/pull/1630) on 2026-12-19. See [release state](../../../../STATUS.md#release-state) for availability.

## Finding before #1630

`t` has a struct column `a` with a field `x`, and the other table of the join is given the alias `a`:
`SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x`.

Spark reads `t.a.x` as the field `x` of `t`'s struct column and returns 1, 2, 4. RePark binds `t.a.x` to the
joined relation `a`, so the condition compares `a.x` with itself and the statement returns 24 rows. A comma join
does the same, and `INSERT INTO t2 SELECT ...` stores the 24 rows.

It is the shape of card
[DML-NESTED-TARGET-PATH-CAPTURE-1](../cards-2026-11-30/dml-nested-target-path-capture-1-card-2026-12-06.md)
outside a subquery. #1625 refuses that shape inside a subquery, a derived table and a CTE; a join at the top
level of a statement is not refused.

Up: [map.md](map.md).
