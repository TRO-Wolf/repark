# `DROP TABLE` on a local warehouse deletes the table's directory

December 22, 2026. The owner decided to match Spark. This document covers a catalog of type `hadoop`
whose warehouse is a local directory, and nothing else.

Spark is 4.1.2 with the Iceberg 1.11.0 runtime and `cache-enabled=false`. "RePark before" is the hosted
wheel of `62b54b179`, whose tree is the base of this branch. Both ran the same script. The answers below
were recorded before any code was written.

## What is left on disk

`t` is a table in the namespace `ns` with two inserts. Where a row does not say otherwise, `DROP TABLE t`
and `DROP TABLE t PURGE` left the same.

| Case | Spark | RePark before, plain | RePark before, `PURGE` |
|---|---|---|---|
| A plain table | nothing, `ns/` is empty | data files, manifests, manifest lists | empty `data/` and `metadata/` |
| `write.data.path` outside the table | the data files outside | all but the version files | an empty directory, **the data files outside are gone** |
| Files outside, taken in with `add_files` | the files outside | all but the version files | **the files outside are gone** |
| Files that Iceberg did not write, in the table directory | nothing | kept | kept |
| Links inside the table directory, to a directory, a file and nothing | the links are gone, their targets stay | links and targets stay | links stay, **the data files behind the link are gone** |
| `gc.enabled=false` | plain: nothing. `PURGE`: refused, all files stay | as a plain table | refused, all files stay |
| A table made with `register_table` from the metadata of `t` | its own directory is gone, `t` is whole | `t` is whole | **the files of `t` are deleted**, then an error |
| The table directory is a link to a table outside the warehouse | the link is gone, the target is whole | the link stays, **the target loses its metadata** | the link stays, **the target loses every file** |
| It is a link to another table of the warehouse | the link is gone, the other table is whole | **the other table is gone** | **the other table and its files are gone** |
| It is a link to the warehouse root, or to a namespace directory | the link is gone, the target is whole | **the version files in the target are gone** | an error, **after files were deleted** |
| The namespace directory is a link to a directory outside the warehouse | the table directory behind it is deleted | data files stay | the files are gone |
| The table directory holds another table | **both tables are gone** | the inner table is whole | the inner table is whole |
| The directory is a table for one catalog and a namespace for another | **the directory and every table in it are gone** | the inner tables are whole | an error, **after an inner table lost files** |

| Statements | Spark | RePark before |
|---|---|---|
| `DROP TABLE`, then `DROP NAMESPACE` | works | refused, "Namespace ns is not empty" |
| `DROP TABLE`, then `CREATE TABLE` of the same name | a new directory, no old file | works, on top of the old files |
| `DROP TABLE` of a name that is a plain directory, or absent | table not found, `IF EXISTS` is quiet | the same |
| The newest metadata file is truncated or empty | refused, nothing deleted | the version files are deleted |
| The version hint names a missing version, or no version file exists | refused, nothing deleted | the same |
| No version hint, or a gap in the versions | the directory is gone | the version files are deleted |
| A directory inside the table cannot be written | succeeds, what could not be deleted stays | succeeds |
| The namespace directory cannot be written | succeeds, an empty `t/` stays | succeeds, the data files stay |
| Another table keeps its data files inside `t` | that table loses them | whole |

Spark deletes file by file, in the order the directory lists them. A Spark process that dies half way
leaves a table that can still be listed and cannot be read.

## What a drop does

1. Load the table. If its newest metadata does not load, refuse and delete nothing, as Spark does.
2. Take the directory from the warehouse, the namespace and the name. The metadata file names a location
   too, and it is not used: a registered table names the directory of another table.
3. Check the directory. Every refusal is in the next section.
4. Create `ns/.repark-dropped-<uuid>/`.
5. Rename `ns/t` to `ns/.repark-dropped-<uuid>/t`. **This is the drop.** Before it the table lists and
   loads, after it the name is free. One rename has no state in between.
6. Look for another table in the moved directory once more, because one could have been created since
   step 3. If there is one, move the directory back and refuse.
7. Delete `ns/.repark-dropped-<uuid>/`. Links are removed and not followed.
8. Delete what earlier drops in this namespace could not finish.

If the table directory is a link to another directory of the warehouse, steps 4 to 7 are one step: the
link is removed, as in Spark.

If the disk is too full to create the directory of step 4, step 5 renames `ns/t` to
`ns/.repark-dropped-<uuid>` itself, so that a drop can free the disk.

`PURGE` does the same. As in Spark, it refuses first if `gc.enabled` is `false`. Files outside the table's
directory stay, whatever the metadata says about them.

## What a drop refuses

Nothing is deleted or moved, and the error names the path.

| The directory | Spark | Reason |
|---|---|---|
| resolves to the warehouse root | removes the link | the owner's rule |
| resolves to a namespace directory | removes the link | the owner's rule |
| lies outside the warehouse once links are resolved, its own or that of the namespace | removes the link, or deletes the directory outside | the owner's rule |
| holds another table at any depth | deletes both | the owner's rule |
| has a subdirectory that cannot be listed | deletes what it can | it could hold another table |
| cannot be moved: no right to write in the namespace, a mount point | deletes what it can | a drop is all or nothing |

"Another table" is a directory below the table's own with a `*.metadata.json` file in its `metadata/`.
That is the rule by which Spark lists a table.

The names `.repark-dropped-…` are reserved. A table or a namespace of that name is refused.

## If the process dies

| Killed | The table | On disk | Removed by |
|---|---|---|---|
| before step 4 | is there | nothing new | |
| after step 4 | is there | an empty `.repark-dropped-<uuid>/` | the next `DROP TABLE` in the namespace, or `DROP NAMESPACE` |
| after step 5, or during step 7 | is gone | `.repark-dropped-<uuid>/` with what is left of the table | the same |

RePark does not report these directories: not in `SHOW NAMESPACES`, `SHOW TABLES` or `listTables`, and not
by name. Spark does not list them as tables. It does list one as a nested namespace,
`SHOW NAMESPACES IN hc.ns`, and its `DROP NAMESPACE` refuses until they are gone. After a drop on a full
disk, Spark lists the directory as a table of the name `.repark-dropped-…`.

A file that cannot be deleted in step 7 does not fail the statement, as in Spark. The table is dropped, a
warning names the directory, and the next drop tries again.

## Sessions that use the table meanwhile

A drop now removes data files, so a write that races with it must not bring the name back, or name files
that are gone. Four rules:

- **A commit does not create the table's directory.** The new version file is written beside the version it
  follows and then linked into place. Between the two, the writer checks that the version it read is still
  there. If the directory was moved away, or another table took the name, the commit is refused with "No
  such table". The version hint follows the same rule.
- **A change stays with the table it was prepared for.** If the table was dropped and created again
  meanwhile, the commit is refused with Java's text, "Table UUID does not match". RePark used to put the
  change into the new table. This check is in the vendored transaction and covers Hadoop version names only.
- **A commit checks its new files before it publishes them.** They must exist at that moment, in the same
  directory. `CREATE TABLE … AS SELECT` needs this most: its data files lie in the table's directory before
  the table exists. If another session creates and drops a table of that name meanwhile, they go with it.
  The statement then fails instead of publishing a table without data.
- **A read that finds a file missing looks again.** If the directory changed since, the lookup starts over.
  It ends with the table or with "not found", not with an error about a missing version.

A query that has started reads its data files one after the other. If the table is dropped meanwhile, it
can fail on a missing file, as in Spark. A write that is refused with "No such table" can leave the
data files that it wrote after the drop, by the rule that
[only a conflict proves a refusal](../perf/iceberg-row-level-writes-2026-12-22.md#files-after-a-failure).
They belong to no table, and the next drop of a table of that name removes them.

Of these, Spark has only the second. A Spark commit that races with a drop, by either engine, can still
create the directory again.

## Limits

- **Tables that share files.** If another table's data files lie in the dropped directory, or
  `register_table` made a second table from the same metadata, that other table loses its files, as in
  Spark. RePark does not look for this, because it would have to read every table of the warehouse.
- **Mounted file systems.** A file system that is mounted inside the table's directory is part of it. Its
  files are deleted, as in Spark.
- **A table that is created inside the directory during a drop** is seen by step 3 or by step 6. Between
  step 6 and step 7 nothing looks any more. Only a process that already works inside the directory can
  create one then, because the path is gone.
- **Object stores.** With an `s3://` warehouse the type uses another catalog, and `DROP TABLE` keeps the
  data files, as before. Spark's catalog calls a recursive delete of the table's prefix there. That is not
  atomic: listing and deleting are separate requests. This was read in the source, not measured. The
  decision is the owner's.
- **`metadata-naming=uuid`, `type=memory`, Glue and S3 Tables** are unchanged.
- **Leftovers of earlier versions.** A directory whose table was dropped by an earlier RePark stays. It is
  not a table, so `DROP TABLE` does not find it. Delete it by hand, or create a table of that name and drop
  it.

## Results

Measured December 22, 2026 on a wheel of this change.

| Check | Result |
|---|---|
| The 20 `drop` cells of the parity matrix | 15 equal Spark, 5 are the refusals above. Before, 2 were equal |
| The 963 older cells | `V3-RL-FILTER` moved to EQUAL, by another commit of the same pull request. No other cell moved |
| A process killed at each of the 25 file-system changes of one drop | the table was whole twice and gone 23 times. The next drop and `DROP NAMESPACE` left an empty warehouse every time |
| Four processes that drop, create, write, compact and read one name, 40 rounds | after every round the table was whole, with every snapshot readable, or absent |
