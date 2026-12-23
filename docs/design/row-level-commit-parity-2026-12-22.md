# Row-level commits that change nothing, their labels, and row ids

December 22–23, 2026. Spark is 4.1.2 with the Iceberg 1.11.0 runtime on a Hadoop catalog over a local
warehouse, `spark.sql.shuffle.partitions=4`, one local executor. "RePark before" is the hosted wheel of
`83881e438`, the base of this branch. Both engines ran the same statements from the same scenario files.
Every answer below was recorded before any code changed. A scenario's table is unpartitioned (`u`) or
partitioned by `cat` (`p`), copy-on-write (`cow`) or merge-on-read (`mor`), format version 2 or 3, and
the statement runs on `main` or on a branch `b` created before it.

## Sources

- Iceberg 1.11.0 Java, tag `apache-iceberg-1.11.0`: `BaseRowDelta.operation()`,
  `BaseOverwriteFiles.operation()`, `StreamingDelete`, `MergeAppend`, `BaseReplacePartitions`,
  `SparkPositionDeltaWrite.commit`, `SparkWrite.CopyOnWriteOperation.commit`, `SparkTable.deleteWhere`.
- The table format specification of that tag, row lineage: the rules for added, modified and moved rows,
  the upgrade from version 2, and the first row id of a data file.

## 1. A statement that changes nothing

### What Spark commits

Sixteen combinations per statement (version × mode × layout × ref), 544 scenarios in all plus 104 that
start from deleted rows and 96 with constant conditions. "Nothing" means Spark wrote no snapshot.

| Statement | Spark | RePark before | RePark after |
|---|---|---|---|
| `DELETE` that matches no row and is not pushed down (`id % 100 = 77`, `IN (subquery)` that is empty) | `overwrite`, no file, on `main` and on a branch | nothing | `overwrite`, no file; a branch `DELETE` with an `IN` subquery fails, before and after |
| `DELETE` pushed down to metadata that matches no row (`id = 999`, `cat = 'zz'`, `id IN (98, 99)`, `id < 0 AND id > 0`) | `delete`, no file | `delete` on `main`, nothing on a branch | `delete`, on `main` and on a branch |
| `DELETE` of rows already deleted | `overwrite` | nothing | `overwrite` |
| `DELETE` or `UPDATE` on a table with no snapshot | `overwrite` | nothing | `overwrite` |
| `DELETE WHERE false`, `1 = 0`, `false AND id % 2 = 0`, `arr[1] = 1 AND 1 = 0`, `prim_col = NULL`, `st = CAST(NULL AS STRUCT<x: INT>)`, a required column `IS NULL` | nothing | nothing, except `IS NULL` on a required column, which committed `delete` | nothing |
| `DELETE WHERE NULL` | copy-on-write: `overwrite`; merge-on-read: refused, `FILTER_NOT_BOOLEAN` | nothing | nothing |
| `UPDATE` that matches no row (`id = 999`, `IN` list, `BETWEEN`, an `UPDATE` of deleted rows) | `overwrite`, no file | nothing | `overwrite`, no file |
| `UPDATE` with a constant condition (`false`, `1 = 0`, `prim_col = NULL`, a required column `IS NULL`, the struct and array cases above) | `overwrite`, no file | nothing | `overwrite`, no file |
| `UPDATE ... WHERE NULL` | refused | nothing | `overwrite`, no file |
| `INSERT` of no row | `append` | `append` | `append` |
| `INSERT OVERWRITE` of no row | `delete` | `delete` | `delete` |
| `MERGE` of every no-op shape (#1646) | `append` when it can only insert, otherwise `overwrite` | the same | the same |
| `DELETE FROM t.branch_b`, `DELETE ... WHERE cat = 'x'` on a merge-on-read branch | metadata delete: the data file is dropped, `delete` | a deletion vector, `delete` | the data file is dropped, `delete` |

Counted over the scenario files, RePark against Spark, before and after: 350 and 478 of 472 and
496 statement scenarios equal (the branch scenarios were measured again after a fix to their order),
64 and 104 of 104 that start from deleted rows, 38 and 66 of 96 with constant conditions, 48 of 56
guard predicates after. What stays different is listed below the rule.

### The rule

Spark commits whenever its row-level plan runs, and its plan runs unless the optimizer folds the
condition of a `DELETE` to `false`. `SparkTable.deleteWhere` skips the commit only for `alwaysFalse`;
`SparkPositionDeltaWrite.commit` and `CopyOnWriteOperation.commit` commit even when they hold no file.
An `UPDATE` keeps its plan whatever the condition. So on the Spark door:

- a `DELETE` or `UPDATE` that changes no row commits an empty `overwrite`; a `DELETE` that the metadata
  path takes commits an empty `delete`;
- a `DELETE` whose condition folds to `false` or to a typed `NULL` commits nothing;
- `INSERT`, `INSERT OVERWRITE` and `MERGE` keep the rule #1646 set, and `MERGE` now reads the same
  session flag as `DELETE` and `UPDATE`.

The native doors keep committing nothing for a `DELETE` or `UPDATE` that changes nothing. One exception
is shared: a metadata `DELETE` whose condition binds to `alwaysFalse` (a required column `IS NULL`,
`WHERE false`) commits nothing on both doors.

What stays different:

- `DELETE WHERE NULL` with an untyped `NULL`: Spark commits `overwrite` for copy-on-write and
  refuses merge-on-read; RePark commits nothing for both (registry row
  `EMPTY-DML-SHARED-GUARD-1-D1`).
- `UPDATE ... WHERE NULL`: Spark refuses it; RePark commits an empty `overwrite`, as for every other
  `UPDATE` that changes nothing (`EMPTY-DML-SHARED-GUARD-1-D2`).
- A `DELETE` on a branch with an `IN` subquery fails on RePark with `unknown catalog datafusion`,
  whatever the subquery returns; the base wheel fails the same way. Spark commits. This is not a
  statement that changes nothing, and it is not changed here.
- The native doors, which keep the ruling of 2026-11-08 and commit nothing.

The owner's brief of 2026-12-22 asks the Spark door to commit what Spark commits; it supersedes
ruling D of 2026-11-08 there.

### How it is built

One flag, `CommitWhenNothingChanges`, is a session-config extension in the vendored DataFusion
integration. The Spark door installs it. Three places read it: the vendored `DELETE` and `UPDATE`
plans commit an empty `OverwriteFiles` through the statement's write attempt when they changed no row;
the identity `DELETE` and `UPDATE` path does the same through `commit_overwrite_on_ref`, skipping a
`DELETE` whose condition plans to an empty relation; `MERGE` decides its empty commit from it. The
metadata delete takes four-part branch names and commits to the branch. A `DELETE` on a named
branch used to go to a temporary view and the row-level plan whatever its condition; when the
metadata path can serve it, it now keeps its four-part name and reaches that path, as Spark's
`deleteWhere` does. Every empty commit is written
inside the statement's write attempt, so a refused commit leaves no file.

## 2. The operation of a row-level commit

Java 1.11.0 derives the operation from what the commit holds:

| Commit | adds data | removes data | adds deletes | Java 1.11.0 | RePark before | RePark after |
|---|---|---|---|---|---|---|
| overwrite files | no | yes | — | `delete` | `delete` | `delete` |
| overwrite files | yes | no | — | `append` | `append` | `append` |
| overwrite files | yes | yes | — | `overwrite` | `overwrite` | `overwrite` |
| overwrite files | no | no | — | `overwrite` | `overwrite` | `overwrite` |
| row delta | yes | no | no | `append` | **`overwrite`** | `append` |
| row delta | no | no | yes | `delete` | `delete` | `delete` |
| row delta | yes | no | yes | `overwrite` | `overwrite` | `overwrite` |
| row delta | no | yes | no | `overwrite` | `overwrite` | `overwrite` |
| row delta | no | no | no | `overwrite` | `overwrite` | `overwrite` |

Spark labels every measured row-level commit this way (copy-on-write: `-d` delete, `+d -d` overwrite,
`+d` append; merge-on-read: `+x` delete, `+d +x` overwrite, `+d` append; nothing: overwrite; metadata
delete: always delete). RePark differed in one place: a merge-on-read `MERGE` that only adds rows
(8 of 16 combinations), because the vendored row delta kept the 1.10.0 rule. Both rules now live in
`commit_operation.rs` in the vendored transaction crate.

A staged data-only row delta is now an `append`, so `publish_changes` replays it onto a moved head as
Java 1.11.0 does, where it refused before.

Registered, not changed: a `DELETE` that empties every data file it touches is `delete` when the file
layout gives each touched file its own rows and `overwrite` when survivors share a file. RePark keeps
files apart that Spark merged when a file is larger than 10 MiB or `repartition_file_min_size` is 1.
The layout decides the label; the label is not a reason to change the layout.
