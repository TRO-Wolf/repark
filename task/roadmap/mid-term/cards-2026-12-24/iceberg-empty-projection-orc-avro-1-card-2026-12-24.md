# ICEBERG-EMPTY-PROJECTION-ORC-AVRO-1 — a read of an Iceberg table's ORC or Avro files that needs no column fails

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** An error where Spark answers, on a plain
`count(*)`. No wrong value. The published 1.5.13 has it.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1711 (its finding F2, on the base wheel as well); widened by the orchestrator. **Measured:** 2026-12-24 on the
1.5.13 from PyPI and on the wheel of the third candidate (`416f7a286`), over tables the engine wrote itself in
each format and, on the candidate, over tables Spark 4.1.2 wrote. Spark's answers are the review's, measured
live. Raw output outside the tree, in the orchestrator's plan folder (`results/cards-2026-12-24`).

**Status:** filed; goes to the next Iceberg unit (it is a failure where Spark answers).

## Finding

When a statement needs the rows of a table but none of its columns, the Iceberg scan asks its reader for a batch
with no column. The Parquet reader answers with the row count. The ORC and the Avro reader build the batch with
`RecordBatch::try_new`, which refuses a batch that has neither a column nor a row count
(`vendor/iceberg-rust/crates/read/src/arrow/orc_reader.rs`, `avro_reader.rs`; that is where the two readers live
on `staging`, and the 1.5.13, whose tree does not have these files, fails the same way by measurement):

`DataInvalid => Failed to assemble Arrow RecordBatch from decoded ORC columns ... must either specify a row count
or at least one column`

| Statement | Parquet files | ORC or Avro files | Spark 4.1.2 |
|---|---|---|---|
| `SELECT count(*) FROM t`, the table has a merge-on-read delete | answers | **fails** | answers |
| `SELECT count(*) FROM t`, no deletes (answered from the table's statistics) | answers | answers | answers |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 2)` | answers | **fails** | answers |
| `limit(20).groupBy().count()` over a table of ORC, Avro and Parquet files | not run | **fails** in 2 runs of 6, answers 20 in 4 | answers |
| `SELECT 1 FROM t` | answers | **fails** | answers |
| `SELECT count(id) FROM t`; `SELECT count(*) FROM t WHERE id > 1`; `SELECT * FROM t` | answers | answers | answers |

On the candidate, over a table that Spark wrote with ORC files and a row-level delete, `SELECT count(*)` failed
in six runs of six; Spark answers 34,285. Over a table of mixed formats `limit(20).groupBy().count()` answered
20 in four runs and failed in two; why it varies was not traced. The published 1.5.13 was measured over the
engine's own tables: `count(*)` after a merge-on-read delete, a count over a limit and `SELECT 1` fail on ORC
and on Avro and answer on Parquet. For the tables Spark wrote it answers `table not found` under the catalog
setting of the fixtures, so those cells were not run on it. On one processor the message is wrapped as
`file scan task generate failed` (the review's observation; not repeated).

Card EMPTY-PROJECTION-COUNT-1 closed the same error for three other readers on 2026-10-09; these two were not
among them.

## What a unit would do

Give both readers the row count for a batch without columns, and pin `count(*)` over a table with a delete,
`SELECT 1` and a count over a limit for each of the three file formats, with and without deletes, on both doors.

Up: [map.md](map.md).
