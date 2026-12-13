# REF-RETENTION-DROPPED-ON-APPEND-1 — an append drops the main branch's retention values from the newest metadata file

**Rating: S2 (owner, 2026-12-12, "Go with recommendations", where the recommendation was S2).**

**Date:** 2026-11-21. **Filed by:** the records clerk (`claude-haiku-5-5`).
**Source:** an outside gap-map audit of 2026-11-21 (finding id `NEW-fork-3`), replayed on main `dac2af61` by an Opus 5.5 agent on 2026-11-21.

**Status:** filed 2026-11-21. Funded by the owner on 2026-12-12 as the first write-path fix of the three MOR append findings. Fixed on branch `fix/retain1-ref-retention` (unit RETAIN1, 2026-12-12): the fork fix is fork branch `fix/retain1-ref-retention` at `bc7f07c8` (fork PR #400), which RePark pins; its verifier passed with one card ("Not reached" below). The merge is the owner's.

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

## Measured 2026-12-12 (RETAIN1)

**Grid.** 21 write doors x format versions 2 and 3 x three placements = 126 cells on a local hadoop catalog: INSERT
VALUES, INSERT SELECT, INSERT OVERWRITE (static and dynamic, partitioned), `writeTo` append, overwrite(cond) and
overwritePartitions, `saveAsTable` append, `insertInto`, DELETE, UPDATE and MERGE in copy-on-write and
merge-on-read, the branch INSERT, `writeTo`, DELETE and UPDATE on `b1`, `spark.wap.id` with `cherrypick_snapshot`,
and `spark.wap.branch`. Pinned by `crates/repark-iceberg/tests/ref_retention_grid.rs`.

**Spark** keeps all three values of the branch a write moves on 126 of 126 cells, leaves every other ref untouched
(210 of 210), writes one metadata file per commit, and grows `snapshot-log` by 1 on a `main` write and by 0 on a
branch write. A second Spark run gave the same answer on all 336 ref rows.

**Cause.** The fork's `SnapshotProducer::commit` and `CherryPickAction::fast_forward_commit` set the moved ref
with empty retention. RePark could not repair it on its side: `TableCommit` has no public constructor and
`TransactionAction` is crate-private, and a second metadata-only commit is not Spark's behaviour (two files, two
log entries, not atomic).

**Fix.** Both fork sites copy the target branch's retention through `TableMetadata::branch_retention`; a branch
that does not exist yet keeps the empty default. RePark at main (fork `4388b8b9`) dropped all three values on 42 of
42 cells where the moved branch held them; with the pin at `bc7f07c8` it equals Spark on 336 of 336 ref rows (126
kept, 210 untouched, the same log and metadata-file deltas), and the Iceberg matrix is unchanged (EQUAL 704 of 710
cells Spark answers, no cell moved).

**Verifier.** An independent check measured 62 more cells (partial values, a tag beside the moved branch, a branch
created and written in one session, and the procedures `rollback_to_snapshot`, `rollback_to_timestamp`,
`set_current_snapshot`, `fast_forward`, `cherrypick_snapshot` and `publish_changes`): RePark equals Spark on 62 of
62. The rollback, set-current and fast-forward procedures already kept the values before the fix; cherry-pick,
publish and the WAP id dropped them and now keep them. Four seeded defects of its own were each caught.

**Not reached** (no measured door drives them; neither engine has an answer here): a snapshot commit retried after a
conflict (the fix reads the refreshed base), the AWS catalogs (Glue, S3 Tables), and `saveAsTable` overwrite or
`REPLACE TABLE`; the expiry consequence of the kept values.
