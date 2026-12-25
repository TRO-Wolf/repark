# MERGE-SOURCE-READ-TWICE-1 — a MERGE reads its source more than once, and a source that gives other rows the second time stores an id twice

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A MERGE inserts a row whose key is already
in the target, with no error, when the query in its USING clause can return other rows on a second read. The
published 1.5.13 has it. The rating is to be read again once the design unit has measured which sources are
exposed.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1718, on its own tables. **Measured:** 2026-12-25 by the orchestrator on the 1.5.13 from PyPI and on the third
candidate (`416f7a286`), against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live. Raw outputs are outside the
tree, in the orchestrator's plan folder (`results/merge-limited-source`).

**Status:** open. A design unit is briefed; its build joins the repair of MERGE-SOURCE-NULL-ORDER-1, which
changes the same code.

## Finding

`MERGE INTO t USING (SELECT … FROM src LIMIT 15) u ON t.id = u.id WHEN MATCHED THEN UPDATE … WHEN NOT MATCHED
THEN INSERT …`, with no ORDER BY in the source, on more than one processor: a source row whose id is in the
target is inserted instead of updating it. One run updated 0 rows and inserted 15, and five ids were in the
target twice afterwards.

The measurement: a source of 3,200 rows written by 16 inserts, a target that holds every third id (1,067 rows),
as a merge-on-read and as a copy-on-write table, six shapes of source, five runs each on RePark and three on
Spark. A run is right when no id is in the target twice, no row is inserted on a matching id, and updated plus
inserted rows equal the source's rows.

| Source | candidate, 16 processors | 1.5.13, 16 processors | candidate, 1 processor | Spark, merge-on-read | Spark, copy-on-write |
|---|---|---|---|---|---|
| `LIMIT 15` | 0 of 10 | 0 of 10 | 6 of 6 | 3 of 3 | 0 of 3 |
| `LIMIT 15` over a view | 0 of 10 | 0 of 10 | 6 of 6 | 3 of 3 | 2 of 3 |
| `LIMIT 500` | 0 of 10 | 0 of 10 | 6 of 6 | 3 of 3 | 0 of 3 |
| a filter on `rand()` | 10 of 10 | 10 of 10 | 6 of 6 | 3 of 3 | refused by name, 3 of 3 |
| `ORDER BY id LIMIT 15` | 10 of 10 | 10 of 10 | 6 of 6 | 3 of 3 | 3 of 3 |
| a key range | 10 of 10 | 10 of 10 | 6 of 6 | 3 of 3 | 3 of 3 |

The RePark columns add the two table modes. The candidate's columns read the source table that Spark wrote; the
1.5.13 cannot see a table that Spark created in that catalog and read a source it wrote itself. With such a source
the candidate was right in 1 of the 5 merge-on-read runs of `LIMIT 500` and in none of the other limited runs. A
limited run that is not right holds an id twice in most cases; in the others the updated and the inserted rows
come from two different reads and do not add up to the source's rows. Spark is the reference for a merge-on-read
target only: with a copy-on-write target it stores an id twice itself.

## The likely cause

The roadmap intake of 21 August lists it as plausible and unconfirmed (its M17): a MERGE plans its source again
for each pass, where Spark reads it once. Its M18, that the affected files are resolved against the current
snapshot and not a pinned one, is unchecked too. If M17 holds, a source that changes between two reads is
exposed as well, such as a table in a live database or files that another job is writing. That is an inference;
it is not measured.

## Until it is repaired

A source that is sorted on a unique key, or that is a key range, was right in every run. Whether a cached frame
or a source held in a table first is right is for the design unit to prove.

## Repair

Not designed. The design unit counts how often the source is planned and executed for each shape of statement,
measures the sources that change between reads, and prices three cures: one join over one read, the source held
once, and a refusal by name.

Up: [map.md](map.md).
