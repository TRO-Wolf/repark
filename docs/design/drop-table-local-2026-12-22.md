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
  follows and then linked into place. Between the two, the writer checks that the file at the name of the
  version it read is still that file: the same file-system values and the same `table-uuid` and
  `last-updated-ms`, read from the file at that moment. If the directory was moved away, or another table
  took the name, the commit is refused with "No such table". The version hint follows the same rule.
- **A change stays with the table it was prepared for.** If the table was dropped and created again
  meanwhile, the commit is refused with Java's text, "Table UUID does not match". RePark used to put the
  change into the new table. This check is in the vendored transaction and covers Hadoop version names only.
  The UUID it compares is the one of the file that is at the version's name during the commit's lookup,
  never one that a cache holds for that name.
- **A commit checks the files it wrote before it publishes them.** These are the manifest list of each new
  snapshot, the manifests that snapshot wrote, and the data and delete files those manifests add for it.
  Each must exist at that moment, if it lies in the table's directory. `CREATE TABLE … AS SELECT` needs
  this most: its data files lie in the table's directory before the table exists. If another session
  creates and drops a table of that name meanwhile, they go with it. The statement then fails instead of
  publishing a table without data. If the base version or the table's directory is gone too, the error is
  "No such table". Otherwise it names the missing file.
- **A read that finds a file missing looks again.** A lookup that meets a missing version file, or a file
  that was replaced while it was read, starts over, whatever the directory looks like. After eight attempts
  it answers from what is there: no directory, no table. It ends with the table that is there when it
  answers or with "not found", not with an error about a missing version. A table whose version hint names
  a version that is missing while nothing else touches the table keeps its error, "Metadata file for
  version N is missing".

A query that has started reads its data files one after the other. If the table is dropped meanwhile, it
can fail on a missing file, as in Spark. A write that is refused with "No such table" can leave the
data files that it wrote after the drop, by the rule that
[only a conflict proves a refusal](../perf/iceberg-row-level-writes-2026-12-22.md#files-after-a-failure).
They belong to no table, and the next drop of a table of that name removes them.

Of these, Spark has only the second. A Spark commit that races with a drop, by either engine, can still
create the directory again.

### How the catalog tells one file from another

Until December 23 the catalog recognised a file by four values of the file system: device, inode number,
length and modification time. A table that is dropped and created again gets files that can share all
four. ext4 hands a freed inode number out again at once, a table created twice by one statement writes
version files of one length, and file times move in steps: one millisecond on the kernel these were
measured on, two seconds on FAT. A session that held the dropped table's `v1.metadata.json` in its cache
was then handed the old metadata for the new table's file, and a commit prepared on the dropped table was
published on the new one.

A version file is now recognised by those four values together with the `table-uuid` and
`last-updated-ms` read from the file itself. Two tables have two UUIDs, and inside one table a version
file is written once: a commit takes the name with a link that fails if the name exists, and no path of
the catalog writes a version name again after it was taken. So two files at one name are told apart
whatever the inode numbers and the clock do. Both fields stand in the first few hundred bytes of every
metadata file that Iceberg Java and iceberg-rust write. The catalog reads the first 8 KiB through the
descriptor whose values it takes, so the values and the fields describe one file, and reads on only if
the fields are not there. A gzip metadata file is read whole.

Every place that drew the conclusion "this is the file, or the directory, I saw before":

| Place | What it decided | What makes it hold now |
|---|---|---|
| `HadoopCatalog::read_version` (`hadoop/mod.rs`) | the metadata cache's entry for a version name is still the file there: the four values were the object version | the object version carries the file's UUID and time, read from the file in this lookup. The metadata it returns must carry the same two, or the entry is dropped and the lookup starts over, so a cache entry stored under a wrong label is never handed out either |
| the UUID checks of `commit_update` and `publish_beside` (`hadoop/commit.rs`) and of the vendored transaction (`refuse_another_table_of_the_name`) | a commit's base and the current table are one table | they compare with metadata that `read_version` returned, which carries the UUID of the file at the version's name. No vendored file changed |
| `StagedFile::require` (`hadoop/publish.rs`), called by `publish` for the base version | the version the commit read is still at its name when the new version is linked | the identity of the file there, read again, must equal the one taken in the commit's lookup, UUID and time included. The staged file lies in the directory it was written into, so a drop that moves the directory after this check makes the link fail |
| `publish_hint` (`hadoop/commit.rs`) | the version this session linked is still its own before the hint names it | the same `require`, against the identity of what this session wrote |
| `StagedFile::publish` (`hadoop/publish.rs`), when the link reports that the name exists | the file at the name is this writer's own, linked by an earlier try | the name and the staged file lead to one inode, looked up in that order. The staged name is this writer's own, so while it leads to the inode the inode was never freed in between. On a system without inode numbers the two files must hold the same bytes |
| `identity_of` (`hadoop/commit.rs`) | a staged replacement written at the version's name is the file this session staged | the file's UUID and time must be those of the staged metadata |
| `committed` and `remember` (`hadoop/commit.rs`, `hadoop/mod.rs`) | the cache entry for the version this session wrote | the identity is the staged file's values with the UUID and time of the metadata written, which is what a later read of that file finds |
| `current` and `find` (`hadoop/mod.rs`) | a failed lookup looks again only if the `metadata` directory's four values differ before and after the attempt | they draw no conclusion from the directory: a missing or replaced file always starts the lookup over, eight times at most |

`publish_next_version` (`hadoop/storage.rs`), the write of a staged replacement at the next version name,
already compared the UUID read from the base file with the UUID of the bytes it writes, and is unchanged.
The object stores are not touched: their object version is the ETag and their catalogs do not use this
code.

The cost is one open, one read of up to 8 KiB and one close where a `stat` of a path was enough before,
for each version file a lookup or a commit check looks at. A table whose metadata file is large reads the
same 8 KiB.

### What the commit check reads

An entry that a manifest carries over from an older snapshot, with the status `EXISTING`, is not checked.
A merge of manifests, a `DELETE`, `rewrite_manifests` or `rewrite_data_files` copies every entry of each
manifest it rewrites. The first version of this check looked at those entries too. A table that had lost
one data file earlier, by hand or in a partial restore, then refused every such commit with "No such
table", while Spark commits them. Measured on 2026-12-22, and fixed the same day: such a table now takes
the writes to its other partitions as Spark does, and reads of those partitions answer.

| Part of the check | The race it closes | Test |
|---|---|---|
| The data and delete files a new snapshot adds | `CREATE TABLE … AS SELECT` wrote its data files before another session created and dropped a table of that name. An append of a file that went with a drop | `a_create_that_lost_its_files_to_a_drop_is_refused` and `an_append_whose_file_went_with_a_drop_is_refused` in `hadoop/tests/races.rs`. The `CREATE TABLE … AS SELECT` rounds of `test_a_session_uses_a_table_that_another_process_drops_and_creates` |
| The manifest list and the manifests a new snapshot wrote | Two `CREATE TABLE … AS SELECT` of one name with a drop between: the drop takes the first one's manifest list, the second one makes the directory again | `a_create_whose_manifest_list_went_with_a_drop_is_refused` in `hadoop/tests/races.rs` |

A carried-over entry closes no race. It belongs to the base snapshot, and a commit only lands on its own
base: the version file must still be there, and the table must have the same UUID. A drop that moves the
directory away takes the base version with it.

The two-process test meets the first part of the check with another error than before. An `INSERT` wrote
its data file into the directory of one table, a drop took the file away, and the commit was then built
on the table of that name that the other process had created since: the commit's base table had the UUID
of that later table, which was created about 0.1 s after the data file. Its base version is there, so the
error names the missing file, where it used to say "No such table". The commit is refused either way.
That a commit can be built on a later table of the name is older than this check, and the UUID rule does
not see it. If the data file had been written after the drop, the row would land in the later table. This
was read from a diagnostic build and the code, and not measured. It is open.

The check reads back the manifest list and every manifest that the commit wrote, and asks the file system
about each file it adds. Counted with `strace` on 2026-12-22, from staging the version file to linking it:

| Statement | Files read | `stat` on a path | `stat` on an open file | The first version |
|---|---|---|---|---|
| `INSERT` of one row, one data file | 2 | 3 | 2 | the same |
| `INSERT` of 2,000 data files, one manifest | 2 | 2,002 | 2 | the same |
| `DELETE` of one row of a table with one manifest of 10,000 entries | 3, one of them the 10,000 entries | 4 | 3 | 10,003 `stat` on a path |

The `DELETE` writes two manifests: the old one again, with 9,999 entries `EXISTING` and one `DELETED`, and
one with the rewritten file. Besides the check, the same span has one `stat` of the base version and one of
the staged version file.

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
