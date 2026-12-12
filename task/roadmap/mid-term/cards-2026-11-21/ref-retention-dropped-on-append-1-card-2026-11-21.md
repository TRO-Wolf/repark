# REF-RETENTION-DROPPED-ON-APPEND-1 — an append drops the main branch's retention values from the newest metadata file

**Rating: S2 (owner, 2026-12-12, "Go with recommendations", where the recommendation was S2).**

**Date:** 2026-11-21. **Filed by:** the records clerk (`claude-haiku-5-5`).
**Source:** an outside gap-map audit of 2026-11-21 (finding id `NEW-fork-3`), replayed on main `dac2af61` by an Opus 5.5 agent on 2026-11-21.

**Status:** filed 2026-11-21. Funded by the owner on 2026-12-12 as the first write-path fix of the three MOR append findings; a write-path unit with its verifier. Not yet dispatched.

**Severity: S2.** Silently loses the retention policy; no data loss.

## Finding

Setup for the `[M]` cells: Spark 4.1.2 with the Iceberg 1.11.0 jar, Java 17, session zone UTC, ANSI on; RePark built from main `dac2af61`.

- **[M] Spark.** After the append, the main ref keeps min-snapshots 5 and max-age 1555200000 (in its newest metadata file, `v4.metadata.json`).
- **[M] RePark.** The newest file, `v4.metadata.json`, has the main ref `{"type":"branch"}` only, so both values are dropped. The `.refs` view shows null.
- **[M] The probe's gap, now closed.** The probe's RePark side read only the `.refs` metadata view. The replay added a direct read of the newest metadata file, and that read confirms the loss.
- **[M] Controls.** Before the append, both engines show the same Java-made ref. Rows (1),(2) are the same on both.

## Why S2

The retention policy is lost silently. The verdict says a later expire could keep fewer snapshots; the replay did not measure that consequence.

## Scope

The retention values of the main ref across an append's metadata write. The consequence at expiry is not measured.

**Label path:** owner to decide (depends on the workload's reach).

## Re-measured 2026-12-11

It still reproduces on the package built from `main` at `a93d0bedc` (the v1.5.10 write path), and its reach is wider than this card said. The loss shows on SQL `INSERT`, `writeTo().append()` and `saveAsTable(append)`, on format v2 and v3, with live delete files in the table. Only `main` loses its values: a branch (`RETAIN 7 DAYS`, `3 SNAPSHOTS 2 DAYS`) and a tag (`RETAIN 30 DAYS`) keep theirs.

**Source:** the 2026-12-11 MOR append measurement, file `ready.md`, finding 1, cells 6-*. Spark 4.1.2 with the Iceberg 1.11.0 runtime, a local hadoop catalog, ANSI on.

**Statement (cell 6-v2-main-sql).** Spark creates `hc.ns.t` with `format-version` 2 and the three merge-on-read properties, then runs the history: an INSERT of six rows, a merge-on-read DELETE of ids 2 and 5, a merge-on-read UPDATE of id 3. It then runs `ALTER TABLE hc.ns.t CREATE OR REPLACE BRANCH main WITH SNAPSHOT RETENTION 5 SNAPSHOTS 18 DAYS`. RePark registers the newest metadata file with `register_table` and runs `INSERT INTO hc.ns.t VALUES (2,'n2','x'),(7,'n7','y'),(8,'n8','x')`.

**Answers.** After the append, Spark's newest metadata file keeps `min-snapshots-to-keep` 5 and `max-snapshot-age-ms` 1555200000 on `main`. RePark's `v6.metadata.json` has `refs.main` with neither value. The rows are the same on both engines.

**Not known.** The expiry consequence, as in Scope. The reach above was measured only on a local hadoop catalog: copy-on-write, MERGE, INSERT OVERWRITE, branch and WAP appends and AWS catalogs were not measured.

Up: [map.md](map.md).
