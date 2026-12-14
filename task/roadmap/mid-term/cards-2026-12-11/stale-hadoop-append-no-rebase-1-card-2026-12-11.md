# STALE-HADOOP-APPEND-NO-REBASE-1 — a RePark append after another engine's delete is refused, where Spark refreshes and commits

**Rating: S2 (owner, 2026-12-12, "Go with recommendations", where the recommendation was S2).**

**Date:** 2026-12-11. **Filed by:** the records clerk (`claude-haiku-5-5`).
**Source:** the 2026-12-11 MOR append measurement, file `ready.md`, finding 2, cells 5-*, and its retry rows, file `retry.jsonl`. The package built from `main` at `a93d0bedc`; Spark 4.1.2 with the Iceberg 1.11.0 runtime; a local hadoop catalog.

**Status:** filed 2026-12-11; not dispatched. Measured on Glue and S3 Tables on 2026-12-14 (owner, 2026-12-12): the append commits there as Spark's does, so the refusal is the Hadoop catalog's alone ([below](#measured-on-glue-and-s3-tables-2026-12-14)). It extends the 2026-11-22 append in [HADOOP-FACADE-FRESH-SESSION-1](../hadoop-facade-fresh-session-1-card-2026-11-02.md) (the same failure on `SET TBLPROPERTIES`) and the declared ICE-HADOOP-VN-1.

**Severity: S2.** RePark refuses an append that Spark commits. No wrong rows and no lost rows were measured; the refusal leaves orphan files.

## Finding

A RePark session that loaded a table appends to it after another engine committed a delete to that table. RePark refuses the append with `CatalogCommitConflicts` and commits nothing. Spark, in the same situation, refreshes its view of the table and commits. Spark's delete is kept, and no deleted row comes back: the table reads 1, 3u, 6.

A fresh `register_table` of the newest metadata file, followed by the same append, commits. The table then equals Spark's control on every observation, on both readers, in all four cells (5-v2-sql, 5-v2-df, 5-v3-sql, 5-v3-df).

The refused commit leaves orphan files: 5 manifests, 5 manifest lists and 2 data files in cell 5-v2-sql.

## Statement that reproduces it

1. RePark: `CALL hc.system.register_table(table => 'ns.t', metadata_file => '<newest vN.metadata.json>')` (v4 in the measurement), then reads the table.
2. Spark, in another process: `DELETE FROM hc.ns.t WHERE id = 4`, which writes the next metadata file.
3. RePark, in the same session: `INSERT INTO hc.ns.t VALUES (2,'n2','x'),(7,'n7','y'),(8,'n8','x')`, or the same rows through `writeTo().append()`.

Control: a Spark session loads the table through its caching catalog `hc`, deletes through a second catalog `hc2` on the same warehouse, then appends through `hc`. Spark refreshes and commits.

## Both engines' answers

| Step | RePark | Spark (control) |
|---|---|---|
| Append after the foreign delete | refused with `CatalogCommitConflicts`, which reports `v5.metadata.json` as already existing; nothing committed | commits |
| The foreign delete (id 4) | stands | stands |

## What is not known

- REST was not measured. Glue and S3 Tables were, on 2026-12-14 (below).
- Concurrency beyond this case was not measured: parallel commits, and whether RePark's stale reads persist after a foreign commit.
- Unknown commit outcomes were not covered.
- The measurement shows the behaviour only. It does not design a fix.

## Measured on Glue and S3 Tables (2026-12-14)

Run 49199007538 (aws-acceptance `leg=stale-append`, main `c69324a2e`, PR #1600). In each of the 8 cells (Glue and S3
Tables; format v2 and v3; SQL and DataFrame), a RePark session opened after Spark's history loads the table, a second
Spark session deletes id 4, and the same RePark session appends. RePark's append commits, and the table after it equals
Spark's control in every cell: the same 6 rows, count 6. On Glue both sides have 5 snapshots and 6 metadata files. On
S3 Tables both sides read the snapshot and metadata-file counts as `not permitted`, because the run's role lacks
`s3tables:GetTableMetadataLocation`.

The same run measured one more shape, `0-visibility`, on both catalogs. A RePark session opened before Spark creates and
fills a table answers `table ... not found` when it reads that table by name. After `REFRESH TABLE`, the same session
reads the row, and a new session reads it too. The run has no Spark control for this shape (a Spark session opened
before another engine creates the table). It resembles HADOOP-FACADE-FRESH-SESSION-1 on the managed catalogs. It is
not rated.

Up: [map.md](map.md).
