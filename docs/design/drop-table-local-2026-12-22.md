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
  version N is missing". A commit that finds a later version taken and its own free keeps "this commit
  would be lost" only while its base version is still the file it read; otherwise the table was dropped
  meanwhile, and the commit is refused with "No such table". `CREATE TABLE` makes the table's directory
  again when a drop moves it away between the steps of making it, three times at most, before it reports
  "Failed to create directory".

A query that has started reads its data files one after the other. If the table is dropped meanwhile, it
can fail on a missing file, as in Spark. A write that is refused with "No such table" can leave the
data files that it wrote after the drop, by the rule that
[only a conflict proves a refusal](../perf/iceberg-row-level-writes-2026-12-22.md#files-after-a-failure).
They belong to no table, and the next drop of a table of that name removes them.

Of these, Spark has only the second. A Spark commit that races with a drop, by either engine, can still
create the directory again.

### How the catalog tells one file from another

Until this change of 2026-12-22, the catalog recognised a file by four values of the file system:
device, inode number, length and modification time. A table that is dropped and created again gets files
that can share all four. ext4 hands a freed inode number out again at once, a table created twice by one
statement writes version files of one length, and file times move in steps: one millisecond on the kernel
these were measured on, two seconds on FAT. A session that held the dropped table's `v1.metadata.json` in
its cache was then handed the old metadata for the new table's file, and a commit prepared on the dropped
table was published on the new one.

A version file is now recognised by those four values together with the `table-uuid` and
`last-updated-ms` read from the file itself. Two tables have two UUIDs, and inside one table a version
file is written once: a commit takes the name with a link that fails if the name exists, and no path of
the catalog writes a version name again after it was taken. So two files at one name are told apart
whatever the inode numbers and the clock do. Both fields stand in the first few hundred bytes of every
metadata file that Iceberg Java and iceberg-rust write. The catalog reads the first 8 KiB through the
descriptor whose values it takes, so the values and the fields describe one file, and reads on only if
the two fields are not both there or the last value read runs to the end of those 8 KiB, where a number
could be cut in two. A gzip metadata file is unpacked the same way: the first 8 KiB of its text, and
the rest only under the same two conditions.
For a gzip file damaged after those 8 KiB of text the head is therefore the one they name, as for a
plain file cut there, where unpacking it whole gave an error. Its metadata still cannot be read, so a
lookup of it fails as before. Its message takes the short form a damaged plain file gets as well:
"Trying to read compressed metadata file", without the file's path and the end-of-file cause.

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
| `refuse_version_gap` (`hadoop/commit.rs`), called by `commit_update` and `publish_beside` | the next version name is free while a later one is taken, so the table has a gap: "this commit would be lost". It asked for the later name and then for the next one, and took both answers for one directory | the gap counts only if the base version is then still the file the commit read, UUID and time included. Otherwise the table was dropped between the two questions, and the commit is refused with "No such table" |
| `commit_replacement` (`hadoop/commit.rs`), when a later version does not follow a replacement written at the next version name | the file at that name is this session's replacement, so it may be deleted | it is deleted only if its UUID and time are those of the replacement. Otherwise the table was dropped and another one has the name: nothing is deleted, and the replacement is refused with "No such table" |
| `follows` (`hadoop/commit.rs`), for that replacement | a later version follows the replacement when its metadata log names the version and the replacement's time | the later version must also carry the replacement's table UUID. Version names come back after a drop and a create, and on a fast machine the new table's version and the replacement share a millisecond: CI met that once |
| `publish_next_version` (`hadoop/storage.rs`), the write of a staged replacement at the next version name (2026-12-23) | the name is free, so the replacement may be linked there. If a later version was already present, `follows` was left to tell whether that version had been built on the replacement, by the name, the table UUID and the time in the later version's log. A version lost from the same table has the same name and UUID, and the same time whenever it and the replacement fall in one millisecond | a free name below a later version is a gap: the write is refused with "this commit would be lost" before a file is linked. If the base is another table's file, the answer stays "No such table". A later version that `follows` meets was therefore written after the replacement. `commit_staged` (`write/staged_publish.rs`) asks the same question before the replacement's manifests are written, so a refused replacement with rows leaves no file |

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

### A table dropped and created again

Measured on 2026-12-23 between 06:48Z and 08:11Z (UTC) with `racetest.sh` of the review kit. "Before" is
a test binary of `staging` `83881e438` with the tests of this change added, "after" one of this change at
`0a0df9a52`. The tests of `races.rs` ran on processors 16 to 31, one series on ext4 and one on tmpfs at
the same time, each run of `staging` right before the run of this change. The new tests ran on
processors 48 to 63. The load of the machine was 8 to 56 at the start of a run.

| Test | ext4, before | ext4, after | tmpfs, before | tmpfs, after |
|---|---:|---:|---:|---:|
| `a_commit_never_brings_a_dropped_table_back` | 110 of 2,000 | 0 of 5,000 | 0 of 2,000 | 0 of 5,000 |
| `a_staged_version_needs_the_table_it_was_staged_on` | 153 of 2,000 | 0 of 5,000 | 0 of 2,000 | 0 of 5,000 |
| `sessions_that_use_a_table_while_another_drops_it_see_a_whole_table_or_none` | 9 of 2,000 | 0 of 5,000 | 12 of 2,000 | 0 of 5,000 |
| each of the other three tests of `races.rs` | | 0 of 1,000 | | 0 of 1,000 |
| `a_change_prepared_on_a_dropped_table_is_refused_by_a_new_file_with_its_four_values` | 1,000 of 1,000 | 0 of 1,000 | 0 of 1,000 | 0 of 1,000 |
| `a_session_that_holds_the_dropped_table_in_its_cache_reads_the_new_one` | 946 of 1,000 | 0 of 1,000 | 0 of 1,000 | 0 of 1,000 |
| `every_lookup_ends_with_the_table_that_is_there_or_none_while_the_name_is_dropped_and_created` | 36 of 1,000 | 0 of 1,000 | 92 of 1,000 | 0 of 1,000 |

The two tests of rule 2 failed through the cache. A scratch build of `staging` `b8a2a16db` printed what
each check saw, in 2,000 runs of each test on ext4. In each of the 22 commits that landed, the lookup of
the vendored transaction was handed the dropped table's metadata from the cache while the file at the name
held the new table, so `refuse_another_table_of_the_name` compared the old UUID with itself.
`commit_update` was handed the same entry, and `StagedFile::require` found the four values it expected,
equal to the nanosecond. The 3 replacements that landed all wrote beside the base version, through
`publish_beside` and the same entry. In the same runs the other form was refused by
`publish_next_version`, which reads the UUID from the base file. The failures of the third test before
this change name a version file as missing, and left through the lookup loop.

An earlier count, on the first version of this change, found a door that the list above did not have
then. In 1 of 4,949 runs of the third test on tmpfs a commit was refused with "Cannot commit version 2 of
table ns.t: that version is missing, but …/v3.metadata.json exists": `refuse_version_gap` had asked for
`v3`, then for `v2`, and a drop and a create landed between the two questions. Next to it, the
replacement path deleted the file at its version name on such a gap. On `staging`,
`a_replacement_never_deletes_a_version_of_the_table_created_since` sees it delete the new table's
`v2.metadata.json` and answer with that error. The first CI run of that test then met `follows`: on the
hosted runner the new table's `v2` and the replacement were written in the same millisecond. The test
now gives them the same millisecond in every run, and fails without the UUID check of `follows`.
`a_version_gap_is_a_damaged_table_only_while_the_base_is_the_file_the_commit_read` checks the decision
of `refuse_version_gap` on its own, and `a_commit_into_a_version_gap_is_refused_and_changes_nothing`
still finds the damaged table's error.

On 2026-12-23 that last test failed in 17 to 25 of 200 runs on tmpfs and in 1 of 200 on ext4. The test
binary was built at the optimisation level CI uses since #1667; a build without optimisation never
failed in 200 runs. The plain commit was refused each time. The replacement was accepted: it is written
at `v2.metadata.json`, the name of the lost version, and `follows` took `v3` for a version built on it.
The lost `v2` and the replacement had been built in the same millisecond, so the log of `v3` named the
replacement's name and time, and the table UUID is the same table's. `publish_next_version` now refuses
to write a version below a later one (the last row of the table of places above).
`a_replacement_into_a_version_gap_is_refused_at_the_lost_versions_own_moment` gives the lost version
the replacement's time in every run, and the replacement was accepted in 50 of 50 runs before the
change. `a_next_version_is_not_written_into_a_gap_below_a_later_version` checks the write on its own:
a gap, another table's base, a free name with no later version, and a taken name.
`a_replacement_with_rows_into_a_version_gap_leaves_no_file` commits a replacement with one data file
through `commit_staged`: refused at the write alone, it left its manifest and its manifest list in 20
of 20 runs, because nothing had been handed to the catalog yet for the clean-up to read.

`a_change_prepared_on_a_dropped_table_is_refused_by_a_new_file_with_its_four_values` drops and creates
the table in one warehouse until the new `v1.metadata.json` has the old file's device, inode number and
length, gives it the old modification time and checks that the four values agree. Then it commits,
replaces, or replaces beside the base. Before this change the four values agreed within 6 rounds in each
of the 1,000 runs on ext4, in the first round in 576 of them, and within 36 rounds in an earlier count
at a lower load. On tmpfs, which never hands an inode number
out again, they never agree: the test then publishes after the 64th round and checks the refusal without
the collision. `a_session_that_holds_the_dropped_table_in_its_cache_reads_the_new_one` does the same
through two SQL sessions and reads the new table's column and row. Before this change the reader was
handed the dropped table's metadata and failed on its data file, in each run in which the four values
agreed within 64 rounds. `every_lookup_ends_with_the_table_that_is_there_or_none_while_the_name_is_dropped_and_created`
runs `load_table`, `table_exists`, `drop_table`, `create_table` and a commit in five tasks while a sixth
drops and creates the name 300 times. Before this change a lookup was handed "Failed to read file
…/v1.metadata.json" or "Metadata file for version 1 is missing", or `CREATE TABLE` "Failed to create
directory": "File exists" or "No such file or directory".

Since #1672 (2026-12-23) the two collision tests make their collision and no longer wait for the file
system to bring it about. Before the drop a second hard link keeps the dropped version file's inode.
Once the table exists again, the new version file's bytes are written into that inode, it is moved onto
the version file's name and given the old modification time, and the four values are asserted before
the statement under test, on ext4 and on tmpfs alike. The session test compares two tables made by
`CREATE TABLE` alone and tells them apart by column name (`id`, then `nr`), because a version file
written after an insert carries a random snapshot id whose number of digits changes the file's length.
The counts in the paragraph above were taken with the tests as they were before.

The two-process race of the review kit, 100 rounds of an `INSERT` writer against a drop, and against a
drop and a create, gave `PROBLEMS 0` on every wheel of this change. Its writer was refused with "not
found" or "No such table", and on tmpfs once on the `ci` wheel of `0a0df9a52` (3 times on that of the
first version, 114 times on a release wheel) with `Failed to read file` of a manifest or a manifest list.
On `staging` it was 8 times on the `ci` wheel of `818517eec` and 122 times on the release wheel of
`b8a2a16db`. That release wheel gave `PROBLEMS 1` once on ext4, in a run whose round lines were not kept,
and `PROBLEMS 0` when run again. Each such file was written 2 to 54 ms before the drop began, and the
`INSERT` that failed on it ended 3 to 6 ms after it began. That `INSERT` had loaded the table before the
drop, and read the manifests of the snapshot it follows after the drop took them. This is the case of the
paragraph after the four rules, and it stays as it was.

The cost, on release builds of `staging` `83881e438` and of this change at `0a0df9a52`, the table with
one snapshot:

| Process | `strace -f -c`, before | after | `instructions:u`, before | after |
|---|---:|---:|---:|---:|
| no statement | 5,142 | 5,150 | 802,116,046 | 802,230,990 |
| one `SELECT` of a row | 5,734 | 5,754 | 893,845,340 | 894,544,522 |
| 20 single-row `INSERT`s, system calls | 11,406 | 12,046 | | |
| 200 single-row `INSERT`s, instructions | | | 38,016,789,602 | 38,030,654,253 |

Instructions are the mean of three alternating rounds. A lookup now opens the version file, reads up to 8
KiB and closes it, where it took the values of the path before. One `INSERT` makes 14 lookups, so it
makes 15 more `openat`, `read` and `close` and 13 fewer `statx`: 32 more system calls on 313, and 69,000
more instructions on 190 million, about the spread of `staging`'s own rounds. A table with 2,000 snapshots
and a `v2001.metadata.json` of 1,533,783 bytes costs the same 15 calls and 82,000 instructions on 337
million. Its metadata file is not read again, because both fields stand in its first 8 KiB.
