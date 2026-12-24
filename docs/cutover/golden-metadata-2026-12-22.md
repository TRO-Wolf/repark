# Golden Iceberg metadata, December 22, 2026

**A mechanical change to the Iceberg write code can now be checked file by file.** The
[recorder](../../python/repark-parity/src/repark_parity/icegolden/map.md) runs one fixed script of
Iceberg statements on a wheel and keeps a canonical form of the table metadata, manifests, file
statistics and visible rows after each statement. The first baseline below was the staging wheel
that contains [#1646](branch-merge-2026-12-21.md); since December 23 it is the wheel of #1677. It
is a change detector. It does not certify a release or change a production label.

## Why it exists

The 842-cell matrix read 99.2 % on a build that lost rows in a branch MERGE. The matrix compares
one statement at a time and mostly in format version 2. Code that writes Iceberg tables is about
to move between crates, so an unintended change has to show even where nobody wrote a case.

## Recordings

| Recording | Origin | SHA-256 |
|---|---|---|
| Baseline since December 23 | [Hosted wheel of #1677 at e43f0e801](https://github.com/TRO-Wolf/repark/actions/runs/51325629100) | `1ba4f06ba815a9dc118775ed219c352daf4c9b278395a931b2a527dae0f2846e` |
| First baseline | [Hosted staging wheel at 9f29821d2](https://github.com/TRO-Wolf/repark/actions/runs/50957159782) | `54e5d6c57ac5b9d908c4a108e6e45e8be7df2c54bef0f2b8fceb64c18d6949f3` |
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
| Wheel of #1677 recorded nine times, three each on 4, 26 and 64 processors | Byte-identical every time |
| Baseline of December 23 against Spark, logical level | Equal in 66 of 66 tables |
| `make golden-check` on the baseline's wheel, both levels | `Spark: EQUAL (logical)`, `Baseline: EQUAL (exact)` and `Baseline: EQUAL (logical)` |

The control wheel differs exactly where #1646 changed behavior:

- A MERGE into a branch lost rows or failed (`refs`, `audit`). In `refs-identity-v2-cow` the
  branch held 14 rows where the baseline holds 13, because a delete was skipped. In
  `refs-plain-v2-cow` the statement refused.
- An empty CTAS and an empty insert-only MERGE committed no snapshot (`replace`, `empty`).
- An insert-only merge-on-read MERGE was labelled `overwrite` instead of `append`
  (`write-*-mor`).

## Known differences from Spark in the baseline

None at the logical level since the baseline of December 23 below. The first baseline differed in
four tables, `empty-v2-cow`, `empty-v2-mor`, `empty-v3-cow` and `empty-v3-mor`, and only in
snapshot history. In these three statements Spark commits an `overwrite` snapshot without files
and RePark committed nothing:

| Step | Statement |
|---:|---|
| 5 | `DELETE FROM t WHERE id % 100 = 99`, no row matches and the predicate cannot be pushed down |
| 6 | `UPDATE t SET v = 1 WHERE id < 0`, no row matches |
| 11 | `UPDATE t SET v = 1` on an empty table |

[#1677](../design/row-level-commit-parity-2026-12-22.md) commits the same snapshots, so `check`
prints `Spark: EQUAL (logical)`. A unit test pins that the baseline and Spark are equal on every
table they share.

`DROP TABLE` differed too, in files that no table references. In `replace` the drop removed the
metadata JSON files and left the manifests and data files on disk. Since #1659 it removes them all,
as Spark's Hadoop catalog does.

## The baseline of December 23

Since #1654 a copy-on-write rewrite keeps one file per file, so the first baseline differed from a
fresh recording at the exact level in 4 of 1,001 steps: steps 3 and 6 of `scale-v2-cow` and
`scale-v3-cow`. The logical level was equal. Before replacing the baseline, the wheel of #1677 at
`a855d2ef6` was recorded three times on each of 4, 26 and 64 processors (`taskset`, two workers):

| Processors | Run 1 | Run 2 | Run 3 |
|---:|---|---|---|
| 4 | equal | equal | equal |
| 26 | equal | equal | equal |
| 64 | equal | equal | equal |

The nine recordings were byte-identical, SHA-256 `ea50cd6c66ed8480…`. The layout does not depend
on the processor count, so the baseline was replaced. Against the first baseline they differed in 8
tables and 34 steps at the exact level: the `scale` steps above, the four `empty` tables, and step
9 of `replace-v2` and `replace-v3`, the `DROP TABLE` of #1659.

The baseline is the hosted wheel of #1677 at `e43f0e801`, recorded on all 64 processors. Recorded
again on 4, 26 and 64, it gave three byte-identical files, equal to the baseline at the exact level,
and equal to the nine recordings above.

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
