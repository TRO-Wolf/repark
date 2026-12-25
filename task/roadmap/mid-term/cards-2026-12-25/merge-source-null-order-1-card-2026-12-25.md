# MERGE-SOURCE-NULL-ORDER-1 — a bare `ORDER BY` inside a MERGE's source places NULLs the DataFusion way

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** A MERGE stores other rows than Spark, with
no error, when the query in its USING clause ranks or cuts by a column that holds a NULL and names no NULLS
placement. The published 1.5.13 and `main` have it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the lane of the window
repair (#1719), in its step 0. **Measured:** 2026-12-24 by the orchestrator on the 1.5.13 from PyPI, on `main`
(`e6f3a0eb8`) and on the third candidate (`416f7a286`), against Spark 4.1.2 live; the candidate and Spark with
ANSI on and off. Raw outputs are outside the tree, in the orchestrator's plan folder (`results/merge-null-order`).

**Status:** open. Its repair is pull request #1723, in review since 2026-12-25.

## Finding

Spark sorts NULL first in ascending order and last in descending order; DataFusion does the opposite. The Spark
door gives every bare sort key Spark's placement (`apply_spark_order_by_defaults`,
`crates/repark-spark/src/spark_ast.rs`). The query in a MERGE's USING clause does not pass through it.

Over a source of four rows whose sort column holds one NULL: ten window orderings and four top-n cuts, each as
SELECT, as INSERT, as MERGE and in further forms, 98 cells in all. On each of the three RePark builds:

- **18 MERGE cells store other rows than Spark.** 14 of 20 have a window in the source (`row_number`, `rank`,
  `lag`, `first_value` or a running sum over `ORDER BY k`, as WHEN MATCHED UPDATE and as WHEN NOT MATCHED INSERT);
  4 of 8 have `ORDER BY k LIMIT n` in the source (an UPDATE arm and a DELETE arm). For example
  `MERGE … USING (SELECT id, row_number() OVER (ORDER BY k) AS v FROM src) s ON t.id = s.id WHEN MATCHED THEN
  UPDATE SET t.v = s.v` stores (1, 4), (2, 1), (3, 2), (4, 3) where Spark stores (1, 1), (2, 2), (3, 3), (4, 4).
- The other 10 MERGE cells of those 28 write `NULLS FIRST` or `NULLS LAST` out, and are right.
- The same queries are right as SELECT (14 cells), as INSERT … SELECT (14), in the rows a CTAS stores (10), and in
  a MERGE whose source is a view over the query (4).
- 18 cells are refused by name, as before: `WITH … MERGE` (10) and UPDATE and DELETE with an `IN` subquery (8).
- Ten cells differ for another reason, which is not this card's: a CTAS statement returns one empty row where
  Spark returns none.

With ANSI off the candidate and Spark give the same 98 verdicts.

## Repair

Seat the pass where no kind of statement can go around it, the source of a MERGE included, and pin it with
answers recorded from live Spark. The unit also measures every other statement kind that carries a query
(prepared statements, stored views, `F.expr`, string filters) for the same gap, and reports each one it finds.

Up: [map.md](map.md).
