# GROUP-BY-MODIFIER-DROP-1 — `GROUP BY ... WITH ROLLUP` and `WITH CUBE` lost their modifier

**Rating: S0 (owner, 2026-12-17).** A released defect that answers and stores rows unlike Spark's, with no error.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 by a
`claude-opus-5-5` session, on Spark 4.1.2 with Iceberg 1.11.0, ANSI on and off; Spark read every stored table.

**Status:** fixed on main by #1619 (2026-12-17). #1620 (2026-12-18) gave exact answers to two of the three shapes
#1619 refuses. v1.5.11 and the earlier releases measured (v1.0.0, v1.5.8) have the defect.

## Finding

`SELECT k, count(*) FROM t GROUP BY k WITH ROLLUP`: Spark adds the subtotal and grand-total rows; RePark answered
the plain `GROUP BY k`. Of 30 statements with a modifier, 26 answered wrong rows and none equalled Spark. 22 write
runs stored rows unlike Spark's: INSERT INTO, INSERT OVERWRITE, `CREATE TABLE AS SELECT` and a MERGE source, on
copy-on-write and merge-on-read tables, and one INSERT on the native door. The standard spellings `ROLLUP (k)`,
`CUBE (k)` and `GROUPING SETS (...)` and the DataFrame methods `rollup` and `cube` were right.

The cause: `datafusion-sql` 54.1.0 binds the GROUP BY expressions and drops the parsed modifier list, and no RePark
pass read it.

## What #1619 and #1620 do

- #1619 rewrites `GROUP BY a, b WITH ROLLUP` or `WITH CUBE` to the standard spelling at every seat where a
  statement or an expression string enters planning on today's route, and refuses every other modifier shape
  before planning.
- #1620 makes a position (`GROUP BY 1 WITH ROLLUP`) and a key that holds an integer literal (`k % 2`) answer as
  Spark does.
- Still refused where Spark answers, by the owner's yes of 2026-12-17 for the safety release; none counts as
  parity: the Hive form `GROUP BY a, b GROUPING SETS (...)`, and the position and literal shapes #1620's text
  lists (a position at or after a star among them).

Related: [TABLESAMPLE-DROP-1](tablesample-drop-1-card-2026-12-18.md), the same class.

Up: [map.md](map.md).
