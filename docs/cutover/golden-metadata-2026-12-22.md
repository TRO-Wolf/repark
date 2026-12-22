# Golden Iceberg metadata, December 22, 2026

**A mechanical change to the Iceberg write code can now be checked file by file.** The
[recorder](../../python/repark-parity/src/repark_parity/icegolden/map.md) runs one fixed script of
Iceberg statements on a wheel and keeps a canonical form of the table metadata, manifests, file
statistics and visible rows after each statement. The baseline below is the staging wheel that
contains [#1646](branch-merge-2026-12-21.md). It is a change detector. It does not certify a
release or change a production label.

## Why it exists

The 842-cell matrix read 99.2 % on a build that lost rows in a branch MERGE. The matrix compares
one statement at a time and mostly in format version 2. Code that writes Iceberg tables is about
to move between crates, so an unintended change has to show even where nobody wrote a case.

## Recordings

| Recording | Origin | SHA-256 |
|---|---|---|
| Baseline | [Hosted staging wheel at 9f29821d2](https://github.com/TRO-Wolf/repark/actions/runs/50957159782) | `54e5d6c57ac5b9d908c4a108e6e45e8be7df2c54bef0f2b8fceb64c18d6949f3` |
| Control | [Hosted staging wheel at 7681a8f07](https://github.com/TRO-Wolf/repark/actions/runs/50876128289), before #1646 | `4c18b5a4b7aa53d0d0f7000c1892fc2b6958d7cb0c4fbf1f72ce4a1b2cfa022a` |
| Reference | Spark 4.1.2 with Iceberg 1.11.0 on one core | runtime jar `d6ea6c5d099288daeb7d5a92061bd3d7d8f296492632b42378e5f2f0e3066242` |

The script has 67 tables and 1,001 steps. The Spark reference has the 66 tables of the Spark
door. The committed files are 125 KB and 12 KB.

## Results

| Check | Result |
|---|---|
| Same wheel recorded ten more times, with one to eight workers, on all processors and on four | Equal every time |
| Wheel before #1646 against the baseline | Different in 27 tables, 217 steps |
| Baseline against Spark, logical level | Equal in 62 of 66 tables |
| Rows read by the engine against rows built from the files | Equal on every ref after every step, for the baseline and for Spark |

The control wheel differs exactly where #1646 changed behavior:

- A MERGE into a branch lost rows or failed (`refs`, `audit`). In `refs-identity-v2-cow` the
  branch held 14 rows where the baseline holds 13, because a delete was skipped. In
  `refs-plain-v2-cow` the statement refused.
- An empty CTAS and an empty insert-only MERGE committed no snapshot (`replace`, `empty`).
- An insert-only merge-on-read MERGE was labelled `overwrite` instead of `append`
  (`write-*-mor`).

## Known differences from Spark in the baseline

Four tables differ, `empty-v2-cow`, `empty-v2-mor`, `empty-v3-cow` and `empty-v3-mor`, and only in
snapshot history. The rows are the same. In these three statements Spark commits an `overwrite`
snapshot without files and RePark commits nothing:

| Step | Statement |
|---:|---|
| 5 | `DELETE FROM t WHERE id % 100 = 99`, no row matches and the predicate cannot be pushed down |
| 6 | `UPDATE t SET v = 1 WHERE id < 0`, no row matches |
| 11 | `UPDATE t SET v = 1` on an empty table |

`check` prints these differences on every run, and a unit test pins the exact set. If RePark
starts to commit the snapshot, the check reports a changed step and the test fails until both
recordings are reviewed.

`DROP TABLE` also differs, in files that no table references. In `replace` the drop removed the
metadata JSON files and left the manifests and data files on disk. Spark's Hadoop catalog removes
the directory. The exact recording lists the files that were left.

## Limits

- One writer, one partition and one scan or write task at a time. Row order inside a rewritten
  file depends on random file names in RePark, so it is not compared.
- Local tables in the `hadoop` catalog. The in-memory, Glue and S3 Tables catalogs name metadata
  files differently and are not covered.
- `register_table`, `add_files`, `migrate`, `snapshot`, `rewrite_table_path` and the RePark-only
  partitioning procedures are not in the script. Orphan removal runs as a dry run.
- No equality deletes. RePark does not write them.
- The native door runs CREATE TABLE, INSERT, UPDATE and DELETE only. Its Python entry point
  refuses MERGE, ALTER TABLE and table options.
- No CI job runs the check. Run `make golden-check` on the wheel of a pull request that moves
  Iceberg code.
