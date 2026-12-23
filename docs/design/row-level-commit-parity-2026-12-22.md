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

Counted over the scenario files, RePark against Spark, before and after, the after on the hosted
wheel at `e43f0e801`:

- statement scenarios: 350 of 472 before, 496 of 496 after; the branch scenarios were measured again
  after a fix to their order;
- scenarios that start from deleted rows: 64 and 104 of 104;
- scenarios with constant conditions: 38 and 76 of 96;
- guard predicates: 48 of 56 after.

The 20 constant cases and the 8 guard predicates that still differ are the `NULL` conditions and the
branch `DELETE` with an `IN` subquery listed below the rule.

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
is shared: a metadata `DELETE` whose condition binds to `alwaysFalse` (a required column `IS NULL`)
commits nothing on both doors. `WHERE false` stays on the row-level route, where the planner commits
nothing.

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

This follows the release owner's approval of 2026-12-22 to fix the measured differences from Spark.
On the Spark door it replaces what ruling D of 2026-11-08 declared; the flag below switches it.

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

## 3. Row ids on format version 3

### The rules

- A row written by an `INSERT`, or a new row of a `MERGE`, has a null `_row_id` and a null
  `_last_updated_sequence_number` in the file; it reads as `first_row_id + position` and the sequence
  number of its file.
- A row a statement changed is written with its `_row_id` and a null sequence number.
- A row a statement copied unchanged is written with both values.
- After an upgrade from version 2, the files written before it have no `first_row_id`; their rows read
  null. The first version-3 snapshot gives every such data manifest a `first_row_id`, so their rows
  then read `first_row_id + position`. A copy-on-write rewrite of such a file must keep the position
  of every row, or the inherited ids move.
- Spark does not fix the order across source files. Within one source file, rows keep their order:
  copy-on-write writes the file's rows in place, and merge-on-read writes the changed rows in scan
  order. Across files, the order is Spark's planning order. Two Spark runs of the same 40 generated
  sequences gave different ids in 6 of them, and every other column was equal: four copies of a table
  into itself, one merge-on-read `UPDATE` and one partitioned copy-on-write `UPDATE` after an
  upgrade. A probe of 12 files written before an upgrade, with one row changed in each, gave the
  changed rows neither the order of the file names nor the order in which the files were written.
- So RePark keeps this rule, and the generated check holds both engines to it: the rows that take an
  id in a statement get the same set of ids as in Spark, and their ids increase with their position in
  the file they came from. Every other value is compared exactly, and an id given that way is then
  compared through the pairing of that statement.

### What Spark answers, and RePark before and after

75 scenarios, 62 equal before.

| Case | Spark | RePark before | RePark after |
|---|---|---|---|
| copy-on-write `UPDATE`, `MERGE` after an upgrade, unpartitioned and partitioned, after a version-2 delete, twice | the changed row keeps its place in the rewritten file | changed rows are written after the kept rows, so the inherited ids of the rows behind them move | every row keeps its place |
| `INSERT INTO t SELECT ... FROM t` after such an `UPDATE` | new ids in the source order | follows the order above | follows the kept order |
| merge-on-read and non-upgraded tables | — | equal | equal |
| `INSERT OVERWRITE t SELECT ... FROM t` partitioned, and a merge-on-read self insert | new ids in Spark's task order | new ids in partition order | the same set of ids in RePark's order, which the ruling of 2026-12-22 counts as equal |
| `CREATE TABLE ... AS SELECT _row_id ...`, `INSERT ... SELECT _row_id ...` | answers; the copy holds the source ids as data, its own ids are new | refused | answers as Spark does, the same set of new ids |
| lineage columns with `VERSION AS OF`, `TIMESTAMP AS OF`, a branch, a tag, with a projection and a filter | answers from that snapshot | refused, `V3-ROWID-2` | answers from that snapshot, equal |

After, on the hosted wheel at `e43f0e801`: 71 of the 75 scenarios equal. The other 4 are copies (`INSERT INTO t SELECT ... FROM t`,
`INSERT OVERWRITE t SELECT ... FROM t` and `INSERT INTO c SELECT ... FROM t`) whose new ids are the
same set in another order across source files. The ruling covers copies of a table into itself;
the copy into another table reads the same way and is the same case.

The matrix cell `L-CTAS-SOURCE` is such a copy. Its four new rows take the ids 4 to 7 on both
engines. Spark gives them in the order of the source rows, and RePark gives the row from the second
source file the first id. Its override compares the lineage with `row_id_unordered`, as the override of
`L-INSERT-OVERWRITE` does under ruling C-5. That rule is coarser than the one above. It
compares the set of ids and every other column exactly, but it does not pair an id with its row for
the rows the copy kept. The generated check does that.

### The generated check

`python/repark/tests/iceberg/test_v3_lineage_sequences.py` generates 40 sequences from seed
`20261223` (`_v3_lineage_sequences_cells.py`): a table of version 3, or of version 2 upgraded to 3,
copy-on-write or merge-on-read, partitioned or not, and four to seven random `INSERT`, `UPDATE`,
`DELETE`, `MERGE` and copy statements. It reads every row with `_row_id`,
`_last_updated_sequence_number`, `_file` and `_pos` after each statement and checks that no two
live rows share an id, that a row a statement did not change keeps both values, that rows which take
an id keep the order of their source file, and that rows and lineage equal Spark's recorded
answers under the rule above. `_record_v3_lineage_sequences_oracle.py --rewrite` records Spark's
answers with Java 17, PySpark 4.1.2 and `SPARK_ICEBERG_JAR` naming the Iceberg 1.11.0 runtime;
without `--rewrite` it compares and exits 1 on a difference. Pytest does not collect it.

Spark satisfied the rule for all 98 rows that took an id in a statement. The wheel of the base
failed the file-order check and 11 of 40 sequences: seven copy-on-write sequences after an upgrade,
where the ids did not keep the order of their file, and four merge-on-read sequences whose sequence
numbers were lower than Spark's, because RePark did not commit the statements that changed nothing.
The head passes all 40, on four processors.

### Tables RePark already wrote

The wheel of the base passed both invariants on all 40 sequences: no two live rows shared an id, and
a row a statement did not change kept its id and sequence number. What differs in a table it wrote:

- a copy-on-write `UPDATE` or `MERGE`, a `MERGE` that deletes included, that rewrote a file written before an upgrade to
  version 3, as the first version-3 commit to touch that file, gave the rows of that file their ids
  in another order than their positions: the changed rows took the last ids. Seven of the 40 base
  sequences show it. The ids are unique and
  stay as they read now; this change does not rewrite them.
- statements that changed nothing committed no snapshot, so later sequence numbers are lower than
  Spark's would be. That is history, not a fault in the rows.
- reads of lineage columns under time travel, and copies that read them, were refused, so no table
  holds a wrong value from them.

## 4. Nanosecond cells

The owner approved nanosecond timestamps as a deliberate extension on December 7, 2026: RePark accepts
`TIMESTAMP_NS` and `TIMESTAMPTZ_NS` where Spark 4.1 cannot declare them. The matrix records such a cell
with the `SPARK-CANNOT` verdict, as `TY-TIMESTAMP-NS-SPARK` already does. The six cells
`V3-NS-CREATE`, `V3-NS-CREATE-TZ`, `V3-NS-INSERT`, `V3-NS-PARTITION-DAY`, `V3-NS-DELETE` and
`V3-NS-ADD-COLUMN` take that verdict, citing this section. No behaviour changes.
