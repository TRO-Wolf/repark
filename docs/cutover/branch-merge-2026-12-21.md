# Iceberg branch MERGE and empty writes, December 21

**Keep affected writes on verified Spark.** A copy-on-write MERGE can report
success while skipping branch-only rows. This affects the published Linux
wheel [v1.5.13](m0-qualification-2026-12-20.md#what-ran) and the
[staging wheel](https://github.com/TRO-Wolf/repark/actions/runs/50876128289)
at `7681a8f07` (SHA-256
`4c18b5a4b7aa53d0d0f7000c1892fc2b6958d7cb0c4fbf1f72ce4a1b2cfa022a`).
Both wheels identify as 1.5.13. Historical exposure is unknown.

## Branch reproduction

On a disposable Iceberg v2 warehouse with namespace `hc.ns`, run these
statements in order.

```sql
CREATE TABLE hc.ns.t (id INT, v INT) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='copy-on-write');
INSERT INTO hc.ns.t VALUES (1, 10);
ALTER TABLE hc.ns.t CREATE BRANCH feat;
INSERT INTO hc.ns.t.branch_feat VALUES (2, 20);
CREATE TABLE hc.ns.src (id INT, v INT) USING iceberg;
MERGE INTO hc.ns.t.branch_feat d USING hc.ns.src q ON d.id = q.id
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```

Spark deletes both branch rows. The two affected builds retain `(2,20)`.
Replacing DELETE with `UPDATE SET v = d.v + 1` leaves that row at 20
instead of 21. In a second setup, replace the branch insert with
`DELETE FROM hc.ns.t`. The branch still contains `(1,10)` before MERGE.
The affected builds skip its delete or update because main has no files.

The target scan pinned the branch, but copy-on-write enumerated main's
files when rewriting unmatched rows. Version 2 merge-on-read also looked
up position-delete partitions on main and refused branch-only files.
Both paths now use the target snapshot. The
[branch tests](../../python/repark/tests/writes/test_ice_wap_branch_1.py)
cross both write modes, delete and update, both divergence patterns and
unpartitioned or identity-partitioned tables. On each affected build the
16 cases produced eight incorrect successes and eight refusals. Spark
4.1.2 with Iceberg 1.11.0 independently read the local tables. Check rows
on both refs, an unchanged main snapshot ID and a new branch snapshot
parented by the requested branch head.

## Empty operations and failed creates

An empty staged Spark CTAS or `saveAsTable` must produce one append
snapshot. An insert-only Spark MERGE records an append even if the source
is empty, every row matches or a clause filters every insert. An empty
matched MERGE records an overwrite. Native MERGE retains its existing
empty-change behavior. The [write tests](../../python/repark/tests/writes/test_in_list_scalar_subquery.py)
check repeated no-ops and corrected same-name retries. The
[safety gate](../../python/repark-parity/src/repark_parity/safety/map.md)
now rejects all four missing snapshots and both failed-create directory
changes it previously reported as exceptions.

For default local warehouse locations, a query failure before publication
can remove only empty directories reserved by that create. Preserve existing
directories and contents. Explicit locations, service-managed creation,
process death during a write and ambiguous publication are outside this
cleanup guarantee. Apply the [interruption checks](iceberg-evidence-2026-12-20.md#interrupted-create)
when the writer may have died. Do not infer success from a listing.

Spark was the oracle. For comparison, Sail `d219a985` handles unmatched
source clauses in `crates/sail-iceberg/src/logical/merge.rs`, empty commits
in `crates/sail-iceberg/src/physical_plan/commit/commit_exec.rs` and table
creation in `crates/sail-plan/src/resolver/command/catalog/table.rs`.

## Local results

The Linux x86-64 CI-profile wheel under review had SHA-256
`0ea53836b14bcfa5efd04fc95f6e4ae29f9c01b266362becbf6f64414d8ecedb`.
All 16 branch cases matched Spark in stored rows and snapshot operations.
Spark read both refs from fresh local warehouses. Parent IDs and the
unchanged main head were checked within each warehouse. Additionally,
14 create and merge controls matched Spark, including a nonempty
insert-only merge-on-read that previously recorded an overwrite.

The live local replay covered 565 cases, including 265 attempted writes.
Only the six tracked exceptions changed. Four became matches and two
became clean refusals by both engines. The new totals are 264 matches,
128 improvements from baseline refusals, 54 refusals by both engines,
38 expected overflows and 81 RePark-only refusals. Of these, all 38
refused writes preserved both file contents and snapshot history.

| RePark-only refusal family | Reads | Writes |
|---|---:|---:|
| Equivalent grouping keys and repeated expressions (f1) | 15 | 1 |
| Grouping aliases (f2) | 6 | 1 |
| Combined grouping operators (f3) | 5 | 1 |
| Scalar subquery and IN list variants (f4) | 8 | 8 |
| Native target qualifiers (f5) | 0 | 4 |
| Join aliases and struct paths (f6) | 5 | 3 |
| Additional grouping collisions from #1645 | 4 | 20 |

A separate forced interruption three seconds into a local CTAS again left
two files without a current snapshot. Spark listed the name but could
neither resolve nor read the table. A recovery write on disposable data
produced exactly `(2,1)`, `(3,1)` and `(4,1)` on independent Spark readback.
A normal failed query and abrupt process death require different handling.

## Local qualification checks

The flat matrix recorded 782 exact matches, 84 refusals by both engines
and two known commit-count differences in 868 cases. Both remaining cases
are empty SQL UPDATE operations (`p04`, one per write mode). The stored
rows matched. RePark made zero commits and Spark made one. Six ordinary
create and replace controls met their expected outcomes.

The offline [G8 checker](../../python/repark-parity/src/repark_parity/iceberg_evidence.py)
initially flagged a change from the [December 20 reference](iceberg-evidence-2026-12-20.md).
Only `ice.publish.on.UTC.26.registry_snapshots` and
`ice.publish.off.UTC.26.registry_snapshots` changed. Both counts went from
one to two, matching the Spark answer. The replay and the separate Spark
readback agreed on both changes. Only the statement fingerprint advances.
The 334 identities, Spark storage reference and 2,176 local classifications
remain fixed. Independent Spark readback matched all 334 stored results,
167 per ANSI mode. Of the 334 statement outcomes, 220 matched, eight were
refused by both, 70 differed in value, 32 differed in type and four accepted
a Spark refusal. This local run leaves live catalog qualification open.

## Detection and recovery

Look for MERGE statements with unmatched-source actions on named branches
or write-audit-publish branches. Retain SQL, branch, source and pre-write
snapshots, writer digest, commit result and downstream snapshot IDs.
Compare the intended branch input and output with a Spark replay on a
disposable destination. A successful call, a plausible row count or no
new snapshot can each conceal a skipped update. Mark missing history
unknown. Preserve the existing table and pause affected consumers until
the intended rows and their lineage are clear.

To recover, reconstruct from the retained inputs on a separate Spark
target and verify rows, schema, snapshot parents and downstream results.
Keep the original branch intact for comparison. Obtain approval before
redirecting consumers. Keep the affected writer paused during rollback.
Reinstalling v1.5.13 can reproduce the failure. Local tests do not establish
live catalog behavior or authorize a release.
