# Card COW-UPDATE-UNMATCHED-1: a copy-on-write UPDATE changed rows its WHERE did not select

**Date:** 2026-12-03. **Filed and built by:** `claude-opus-5-5`, on the owner's proxy's Q1 answer of 2026-12-03.
G9-001 and G9-002 of the G9 audit.

**Status:** fixed by PR #1485 (fresh verifier PASS, 2026-12-04), merged immediately before the `UPDATE` part of STORE-STRING-ASSIGN-1 on the owner's word of 2026-12-04; ships in v1.5.9.

**Rating:** S1, label-blocking, as the owner's proxy gave it. The owner, 2026-12-03 about 20:44Z, verbatim: "At present
moment I can't wrap my head around very much, can you spin up a Fable session to ask all of these questions". The
proxy's answer (about 20:48Z), the owner's word for this unit, verbatim:

> Q1. ADOPT, with a bar set before the build. COW-UPDATE-UNMATCHED-1 is S1, label-blocking. Build now: Opus 5.5 xhigh builder, fresh Opus 5.5 high verifier, merge on PASS and green CI.
>  Bar: the 58 UNMATCHED-CHANGED cells become EQUAL; the 307 EQUAL stay EQUAL; the 12 same-seat refusals (G9-021 and the cut survivor) may only become EQUAL or stay refused; 0 cells off Spark on the 393 grid and the 109 unseen; merge-on-read and MERGE cells unchanged; scoreboard 0 off; workload replay 0 moved; a pin goes red when the cast is removed. Size band up to 100 product lines, above it halt and ask. One delta on a FAIL; a second FAIL comes back to the owner, it does not park.
>  Seats: its builder takes the seat this consult frees; its verifier goes ahead of any other verifier that is waiting. The STATUS.md known-issue line rides in this PR.
>  Why: it silently changes rows the statement does not select, on the default write mode, and it is an Iceberg write (inside by A1 whatever the replay reaches, as SIGNED-ZERO-UPDATE-IN-LIST-1 was). The fix copies what merge-on-read already does, and merge-on-read is 88 of 89 EQUAL.

## Divergence

On a copy-on-write table (the default write mode), `UPDATE t SET c = <expr> WHERE <one binary comparison>` (also
`AND`/`OR` of them) rewrote every row of each data file holding a selected row, and when `<expr>`'s type differed
from the column's the rows it did not select came back changed: `SET amt = amt + 1 WHERE id = 1` on a
`DECIMAL(38,10)` column turned the unselected `0.1234567899` into `0.1234567900`; `SET s = dt` (a `DATE`) turned the
unselected `STRING` `'2026-01-05 12:34:56'` into `'2026-01-05'`. Spark 4.1.2 leaves both rows as they were. The
selected row was right in every measured cell. Rows in other files or partitions never changed. Same seat, loud:
`STRING` ← `BOOLEAN` refused (`type_coercion`), `STRING` ← `DATE` with a non-date survivor refused
(`Cannot cast string 'hello'`), and `DECIMAL(38,10)` ← `CAST(5 AS DECIMAL(38,0))` refused when a survivor held 28
integer digits; Spark answers all three. v1.5.8 carries the defect (measured on its product, `pkg-main-13a92649`).

## Cause

`predicate_dml/cow_commit.rs::commit_identity_update_cow` plans `survivors UNION ALL SELECT … FROM newvals`, with the
new values still typed by the `SET` expression (`lineage.rs::project_update_data_batch` keeps each array's type). The
Spark door's union coercion picks a common type with a cut scale for two decimals, and DataFusion's picks `DATE` for
`STRING` against `DATE`; the survivors were cast to it and the writer cast them back. Merge-on-read writes the same
new-value batches with no union, and copy-on-write `MERGE` casts each `SET` value to the column type before its
`CASE`, so neither changes an unselected row.

## Fix

`cow_commit.rs::register_update_values_table` casts every new-value batch to `update_values_schema` (the column types
and the v3 lineage pair) with `merge::cast_one_batch_to_write_schema`, the cast the writer gives merge-on-read's
batches, before the union. Both arms carry the column type, so the survivors pass through unchanged. 16 product lines
added, 7 removed, one file. G9-003 (`STRING` into `DECIMAL`, the store gate) is untouched: it still stores where Spark
refuses.

## Counts (Spark 4.1.2 + Iceberg 1.11.0; main = `pkg-main-13a92649`, head = `pkg-head-8b828c26`)

| measure | main | head |
|---|---|---|
| visible grid (393): `UNMATCHED-CHANGED` | 58 | 0 |
| visible grid: `EQUAL` | 307 | 377 (the 307, the 58, and the 12 same-seat refusals) |
| visible grid: `REFUSED-WHERE-SPARK-ANSWERS` | 21 | 9 (fork `IN`/`BETWEEN` decimal arithmetic, `IN (SELECT 1)`: other seats) |
| visible grid: `BOTH-REFUSED` | 7 | 7 |
| pin cells (108) unlike Spark | 60 | 0 |
| insert corpora (2,116), scoreboard (16,645), workload replay (2,510) moved | — | 0, 0 off, 0 |

The DML grids, the facade and the cost runs are in
[task/wo/cow-update-unmatched-1/evidence/counts.json](../../../wo/cow-update-unmatched-1/evidence/counts.json).

## Pins

`python/repark/tests/writes/test_cow_update_unmatched_1.py` (108 Spark-measured cells, both ANSI modes, v2 and v3,
unpartitioned and partitioned, merge-on-read and `MERGE` controls) and
`crates/repark-iceberg/src/write/predicate_dml/tests/cow_update.rs` (three tests: the `DATE` and `BOOLEAN` into
`STRING` tests are red without the cast, with it on `DECIMAL` only and with it after the union; the `DECIMAL` test is a
control, so a `DECIMAL` scale cut with the cast removed is caught by the facade file).
