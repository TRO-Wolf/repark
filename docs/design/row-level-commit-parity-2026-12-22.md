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
