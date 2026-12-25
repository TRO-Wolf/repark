# MERGE-SOURCE-NULL-ORDER-1 — a bare `ORDER BY` inside a MERGE's source places NULLs the DataFusion way

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** A MERGE stores other rows than Spark, with
no error, when the query in its USING clause ranks or cuts by a column that holds a NULL and names no NULLS
placement. The published 1.5.13 and `main` have it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the lane of the window
repair (#1719), in its step 0. **Measured:** 2026-12-24 by the orchestrator on the 1.5.13 from PyPI, on `main`
(`e6f3a0eb8`) and on the third candidate (`416f7a286`), against Spark 4.1.2 live; the candidate and Spark with
ANSI on and off. Raw outputs are outside the tree, in the orchestrator's plan folder (`results/merge-null-order`).

**Status:** repaired on `staging` by #1723, merged 2026-12-25; not on `main` and in no release. One thing is
left, the error texts of the last section.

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

## Appended 2026-12-25: merged, and what its independent review found

#1723 seats the pass in the router's one parse and in the passthrough's parsed statement, so a MERGE and an
EXPLAIN get Spark's placement; by reading a COPY does too (the Spark door refuses a COPY to the local file
system, so none was run). On the 98 cells of this card the repair's unit measured 70 equal where 52 were;
the 18 MERGE cells all moved to Spark's answer. The independent review ran 80 statements of its own against live Spark, 1,280 cells for
each wheel (format 2 and 3, copy-on-write and merge-on-read, ANSI on and off, 1 and 16 partitions): in no cell is
the wheel before #1723 right and the wheel after it wrong, 44 statements moved onto Spark's rows, and Spark read
back the 1,120 tables the new wheel wrote as RePark reads them. On release wheels it timed no cell above 1.03.

**Left: error texts.** The router now renders its messages from the statement with the placement written in. Of
the review's 46 error probes, 16 changed their text. In 12 the quoted statement now holds a `NULLS FIRST` or
`NULLS LAST` that the user did not write; in three a list of column names shows Spark's placement where it showed
DataFusion's; in one an error position moved by the added words. They are four refusals
`[UNSUPPORTED_MERGE_CONDITION.SUBQUERY]`, and twelve in eight other messages (the
argument errors of four CALL procedures, the DEFAULT error of `ALTER TABLE … ADD COLUMN`, "Unsupported SQL
statement" for `EXPLAIN MERGE` and `EXPLAIN CACHE TABLE … AS`, the suggestions of an unresolved column, a schema
error, and one error location). The DEFAULT error quoted the user's text before, as Spark does; the two
suggestion lists now show the placement that Spark shows. No statement is newly refused or newly answered, and no test pinned any of the texts.
The orchestrator merged with it and ordered the repair.

**The repair, decided later on 2026-12-25.** It is a unit of its own and goes first. The Spark door's session sets
DataFusion's option for the placement of NULL in a bare sort key (`sql_parser.default_null_ordering`, `nulls_min`),
as the `F.expr` context already does, and the pass that writes the placement into the statement is removed from
every seat. Then, by reading, no message can quote a placement its author did not write, and the three lists of
column names keep Spark's placement, because they print the planned sort. The change can reach more than the pass
did. The option applies to every plan of the session: the SQL the product writes itself and an aggregate's ORDER
BY. And with the pass gone, code that reads a placement from a parsed statement finds none where the pass wrote
one; whether a sort order that is stored in table metadata is read that way is not known yet. A unit that builds
nothing audits both before the build.
An unplaced copy of the statement kept for messages was the first plan; it needs five seats and one more for
every later rewrite, and is built only if the audit shows the option cannot be made safe.

Two smaller notes of the review go to that unit: no test would catch the pass starting to place the ORDER BY
inside an aggregate, and the `WITH ORDER` keys of a `CREATE EXTERNAL TABLE` are not placed (the Spark door
refuses that statement at default settings).

Up: [map.md](map.md).
