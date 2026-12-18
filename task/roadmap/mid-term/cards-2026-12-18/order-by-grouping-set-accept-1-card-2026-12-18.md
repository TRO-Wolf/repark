# ORDER-BY-GROUPING-SET-ACCEPT-1 — ORDER BY over a grouping set answers where Spark refuses

**Rating: S3 (owner, 2026-12-18).** A known limit of v1.5.12. No wrong row is answered or stored.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17, by the
reviewer of unit WR2 (`claude-opus-5-5`) and by the orchestrator (28 statements of ORDER BY and HAVING over
grouping sets), on Spark 4.1.2 with Iceberg 1.11.0, on main `1d873bf69` and on #1620's head.

**Status:** filed, not dispatched.

## Finding

Over an aggregate with ROLLUP, CUBE or GROUPING SETS, Spark refuses an ORDER BY that names a grouping column
which is not an output column (`UNRESOLVED_COLUMN`), also inside `max(k)` and `grouping(k)`. RePark answers.

`SELECT k AS m, count(*) AS n FROM u GROUP BY ROLLUP (k) ORDER BY k`: Spark refuses; RePark answers the rollup
rows in the order of `k`. An INSERT through such a statement commits where Spark's refuses. The rows stored are
the rows of the same statement without its ORDER BY.

Of the 28 statements, main answers 10 that Spark refuses, and #1620's head gives the same verdict on all 28. Both
engines answer `sum(v)` over a column that is no key, output names, positions, `grouping_id()` and every HAVING
form tried; over a plain GROUP BY both answer.

#1620 widened the reach by the keys it no longer refuses: `GROUP BY ROLLUP (k % 2) ORDER BY k % 2` answers now,
where main refused it through another defect.

Up: [map.md](map.md).
