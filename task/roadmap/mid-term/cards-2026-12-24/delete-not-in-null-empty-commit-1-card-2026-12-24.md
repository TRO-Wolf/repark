# DELETE-NOT-IN-NULL-EMPTY-COMMIT-1 — a `DELETE` that `NOT IN` with a NULL makes match nothing commits an empty snapshot

**Rating: proposed S3 (the orchestrator; not yet rated by the owner).** One snapshot more than Spark commits. No
row differs. S3 is what its nearest precedent carries: card
[META-DELETE-EMPTY-COMMIT-1](../meta-delete-empty-commit-1-card-2026-11-08.md) of 2026-11-08, a `DELETE` on a
required column that matches no row and commits an empty snapshot. The cost is one commit to the catalog and one
snapshot in the table's history for a statement that changes nothing.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the flat matrix on Glue,
run 51576725753 on `main` `578f39422`: its cells `spark-sql|delete|v2-cow|p04` and `spark-sql|delete|v2-mor|p04`,
two of 886. **Measured again:** 2026-12-24 on a local catalog, on the published 1.5.13 and on a wheel of `staging`
`f501cdcc9`, against Spark 4.1.2 live with Iceberg 1.11.0.

**Status:** filed; queued with the next small write unit, with a cell for the local matrix.

## Finding

`DELETE FROM t WHERE i NOT IN (1, NULL)` is true for no row. Spark folds the condition to false and commits
nothing. RePark commits one snapshot that changes no row, on a version 2 copy-on-write table, a version 2
merge-on-read table and a version 3 merge-on-read table.

Twelve statements that change no row, on those three layouts:

| Wheel | Cells of 36 that differ from Spark | Which |
|---|---|---|
| published 1.5.13 | 18 | every `UPDATE` and `MERGE` that changes no row, and `DELETE ... WHERE i IS NULL AND i = 1`: Spark commits one snapshot, RePark none |
| `staging` `f501cdcc9`, which holds #1677 as `main` does | 3 | this statement on each layout: Spark commits none, RePark one |

`DELETE ... WHERE false`, `WHERE 1 = 0` and `WHERE i = NULL` commit nothing in both engines, and the `UPDATE`
cells with the same condition are equal at one commit each. So between 1.5.13 and this wheel 18 differences
closed and this one opened. By #1677's own description, that change made the Spark door commit what Spark
commits when a row-level statement changes nothing, and commit nothing where the condition folds to false.
That RePark's fold does not reach `NOT IN` with a NULL is read from these cells; it was not traced in the code.

The same difference is in the records of the flat matrix on S3 Tables (run 51584065303), which is green: the
matrix does not grade commit counts on that catalog, where the service adds commits of its own. No check of a
pull request holds such a cell; the flat matrix runs only on AWS.

Up: [map.md](map.md).
