# Branches, tags, write-audit-publish and empty writes, December 22, 2026

**The hosted staging wheel that contains [#1646](branch-merge-2026-12-21.md) stores the same rows
as Spark on every ref in 358 scripts.** In 13 of them its snapshot history differs from Spark.
Those 13 are listed below, stay named in every safety report, and are not counted as matches. This
is a local check on synthetic data. It does not establish historical exposure, certify a release
or change a production label.

## Why these cases exist

The 565-case safety replay and the 842-cell matrix both passed a wheel that skipped rows in a
MERGE into a branch. Neither had a branch that had moved away from main. An ad-hoc probe of these
358 scripts found the loss. They are now the `refs` family of the
[safety replay](../../python/repark-parity/src/repark_parity/safety/map.md).

| Case IDs | Count | Contents |
|---|---:|---|
| `br_*` | 192 | MERGE, UPDATE and DELETE on a branch that main has moved ahead of, emptied or been left behind by |
| `fz_*` | 80 | Generated sequences of writes to main and a branch, then a MERGE. Seeds 7000 to 7079, stored as plain SQL |
| `em_*` | 28 | MERGE with an empty source, with no matching rows, or into a table without a snapshot |
| `cr_*` | 22 | Empty and failed CREATE TABLE AS SELECT, replacement and DataFrame creates, and retries under the same name |
| `nb_*` | 12 | MERGE into a branch that does not exist |
| `wap_*` | 12 | Writes with `spark.wap.branch`, the first of which creates the branch |
| `ins_*` | 8 | Insert-only MERGE with rows to insert |
| `tag_*` | 4 | MERGE into a tag |

The scripts cross format versions 2 and 3, copy-on-write and merge-on-read, and unpartitioned and
identity-partitioned tables.

## Method

The [case file](branch-refs-2026-12-22.jsonl) holds for each script the statements, the Spark
answer (`spark`), the answer of the wheel before #1646 (`staging`) and, where it differs, the
answer of the wheel after it (`policy`). A script passes when all of this equals Spark:

- each statement is accepted or refused
- what a refused statement leaves in the table directory
- whether the table exists, and its field names and types
- the rows on main and on every branch and tag
- the snapshot operations from the root to the head of every ref

Spark reads every RePark table from its files. RePark's own read of every ref must return the same
rows. When both engines refuse, the recorded RePark error must not change. Spark runs on one core.
With two, a two-row insert becomes two files and Spark labels a later DELETE differently.

| Artifact | SHA-256 |
|---|---|
| [Staging at 7681a8f07](https://github.com/TRO-Wolf/repark/actions/runs/50876128289), before #1646 | `4c18b5a4b7aa53d0d0f7000c1892fc2b6958d7cb0c4fbf1f72ce4a1b2cfa022a` |
| [Staging at 9f29821d2](https://github.com/TRO-Wolf/repark/actions/runs/50957159782), with #1646 | `54e5d6c57ac5b9d908c4a108e6e45e8be7df2c54bef0f2b8fceb64c18d6949f3` |

## Results

| Outcome | Before #1646 | With #1646 |
|---|---:|---:|
| Equal to Spark | 166 | 329 |
| Refused by both engines | 16 | 16 |
| Known difference in snapshot history | 5 | 13 |
| Wrong rows on a ref after a reported success | 20 | 0 |
| Refused where Spark succeeds | 105 | 0 |
| Other snapshot history differences | 43 | 0 |
| Refused create left a different directory than Spark | 3 | 0 |

The unit tests replay the answers of the earlier wheel and require each of its 171 failures to
fail. On December 22 the whole safety suite passed on the later wheel with every Spark answer
recomputed, 923 cases and 623 Spark write checks. The earlier wheel failed 177 cases: these 171 and
the six empty writes and failed creates that #1646 had already named.

## Differences from Spark that remain

The rows are identical in all 13 cases.

| Difference | Cases |
|---|---|
| An UPDATE that matches no row commits no snapshot. Spark commits an `overwrite`. | `cr_update_nohit`, `fz_009_v3_m_p`, `fz_015_v2_c_p`, `fz_019_v2_m_p`, `fz_050_v3_c_u`, `fz_060_v3_c_u`, `fz_071_v2_m_p`, `fz_072_v2_c_p` |
| A DELETE that matches no row, with a predicate that cannot be pushed down, commits no snapshot. Spark commits an `overwrite`. | `fz_005_v3_m_u`, `fz_006_v3_c_p`, `fz_018_v3_c_u`, `fz_036_v3_m_p`, `fz_060_v3_c_u`, `fz_069_v2_m_p` |
| A merge-on-read MERGE that only adds rows is labelled `overwrite`. Spark labels it `append`. | `fz_009_v3_m_p` |

The third one was not known before. #1646 fixed the label for a MERGE whose only clause is an
INSERT. The label is still wrong when another clause is present and matches nothing, which is the
usual upsert with only new keys:

```sql
CREATE TABLE hc.ns.t (id INT, v INT) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read');
INSERT INTO hc.ns.t VALUES (1, 10), (2, 20);
MERGE INTO hc.ns.t d USING (SELECT 9 AS id, 900 AS v) q ON d.id = q.id
WHEN MATCHED THEN UPDATE SET v = q.v WHEN NOT MATCHED THEN INSERT *;
```

In 32 reduced scripts over both format versions, both write modes, main and a branch, and four
clause shapes, the 8 merge-on-read scripts that only add rows were labelled `overwrite` by RePark
and `append` by Spark. The other 24 agreed. Incremental append scans and streaming reads treat the
two labels differently, so a consumer can skip or reject the added rows.

A changed history in one of these 13 cases fails unless it equals Spark, which reports `IMPROVED`.
No other case may differ.

## Limits

One local writer in the `hadoop` catalog. The scripts have no concurrent commit, no schema or
partition evolution and no catalog service. The
[golden metadata check](golden-metadata-2026-12-22.md) covers evolution and maintenance.
