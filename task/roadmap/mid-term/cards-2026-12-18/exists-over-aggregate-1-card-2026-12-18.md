# EXISTS-OVER-AGGREGATE-1 — `EXISTS` or `IN` over a correlated aggregate with no GROUP BY answered and stored wrong rows

**Rating: S0 (owner, 2026-12-17).** The owner adopted the delivery plan that treats it as a safety incident: a
released defect that stores or removes rows unlike Spark's, with no error.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-16 and 2026-12-17
by `claude-opus-5-5` sessions, on Spark 4.1.2 with Iceberg 1.11.0, ANSI on and off; Spark read every stored table.

**Status:** contained on main by #1618 (2026-12-17). v1.5.11 and every earlier release measured (v1.0.0 to
v1.5.8) have the defect. Exact answers for the shapes #1618 refuses are not scheduled.

## Finding

A subquery with an aggregate and no GROUP BY returns one row in Spark, whatever it reads.
`SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)`: Spark returns every row of `t`; RePark
returned only the rows with a match in `u`. `NOT EXISTS` returned the unmatched rows where Spark returns none. `IN`
over an aggregate whose value over no rows is not NULL, and the forms with HAVING, were wrong the same way. The
cause is DataFusion 54.1's decorrelation of predicate subqueries: it groups the ungrouped aggregate by the
correlation columns and has no handling for the empty group.

Writes: 46 runs of 25 statements stored or removed rows unlike Spark's. A DELETE with the count form removed rows
where Spark, on a copy-on-write table, refuses the statement and keeps them. A MERGE with the shape in its source,
`INSERT ... SELECT` and `CREATE TABLE AS SELECT` stored wrong rows where both engines answer.

## What #1618 does

- A DELETE with `EXISTS` is allowed only when its subquery projects literals, columns or `*`.
- One rule ahead of the decorrelation gives Spark's answer where that was measured (`EXISTS` becomes a constant,
  `IN` becomes a comparison with a scalar subquery) and refuses every other shape of the family.
- Refused where Spark answers, by the owner's yes of 2026-12-17 for the safety release; none counts as parity:
  the count-form DELETE on a merge-on-read table; a DELETE whose aggregate test does not read the target row;
  `EXISTS` or `IN` with HAVING; `IN` over a DISTINCT aggregate; `EXISTS` or `IN` over a ROLLUP, CUBE or
  GROUPING SETS aggregate that reads the outer row outside the aggregate.

Up: [map.md](map.md).
