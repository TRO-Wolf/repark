# ICEBERG-EMPTY-PROJECTION-ORC-AVRO-1 — a read of an Iceberg table's ORC or Avro files that needs no column fails

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** An error where Spark answers, on a plain
`count(*)`. No wrong value. The published 1.5.13 has it.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1711 (its finding F2, on the base wheel as well); widened by the orchestrator. **Measured:** 2026-12-24 on the
1.5.13 from PyPI, on the wheel of `main`'s product code (`e6f3a0eb8`) and on a release build of `staging`
`72c87ec10`, against Spark 4.1.2 live.

**Status:** filed; goes to the next Iceberg unit (it is a failure where Spark answers).

## Finding

When a statement needs the rows of a table but none of its columns, the Iceberg scan asks its reader for a batch
with no column. The Parquet reader answers with the row count. The ORC and the Avro reader build the batch with
`RecordBatch::try_new`, which refuses a batch that has neither a column nor a row count
(`vendor/iceberg-rust/crates/read/src/arrow/orc_reader.rs`, `avro_reader.rs`):

`DataInvalid => Failed to assemble Arrow RecordBatch from decoded ORC columns ... must either specify a row count
or at least one column`

| Statement | Parquet files | ORC or Avro files | Spark 4.1.2 |
|---|---|---|---|
| `SELECT count(*) FROM t`, the table has a merge-on-read delete | answers | **fails** | answers |
| `SELECT count(*) FROM t`, no deletes (answered from the table's statistics) | answers | answers | answers |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 2)`; `limit(20).groupBy().count()` | answers | **fails** | answers |
| `SELECT 1 FROM t` | answers | **fails** | answers |
| `SELECT count(id) FROM t`; `SELECT count(*) FROM t WHERE id > 1`; `SELECT * FROM t` | answers | answers | answers |

On a table that Spark wrote with ORC files and a row-level delete, `SELECT count(*)` failed in six runs of six;
Spark answers 34,285. On one processor the message is wrapped as `file scan task generate failed`.

Card EMPTY-PROJECTION-COUNT-1 closed the same error for three other readers on 2026-10-09; these two were not
among them.

## What a unit would do

Give both readers the row count for a batch without columns, and pin `count(*)` over a table with a delete,
`SELECT 1` and a count over a limit for each of the three file formats, with and without deletes, on both doors.

Up: [map.md](map.md).
