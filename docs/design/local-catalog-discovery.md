# A `type=hadoop` session and the tables in its warehouse

Measured December 22, 2026. Spark is 4.1.2 with the Iceberg 1.11.0 runtime. "RePark today" is the
hosted wheel of `4e40836bd` (SHA-256 `34d40b9a747ebce729802117ae0053c357a8147e34068559d5b8fc6dc4b0c002`),
whose engine is the one of this branch's base. Both engines had the same two settings:

```
spark.sql.catalog.hc.type      = hadoop
spark.sql.catalog.hc.warehouse = <a local directory>
```

Four warehouses were used: filled by Spark and read by Spark, filled by RePark and read by Spark, and
the same two read by RePark. Spark gave the same answers on both fillings, except where a row says so.
Every Spark answer below was recorded before any code of this change was written.

## The gap

RePark's catalog of this type held its tables in the memory of one session. Tables that Spark or an
earlier RePark session wrote were invisible: `SHOW NAMESPACES` was empty and a read by name failed with
"table not found". The files were there, and a read by path worked.

## Name resolution

`T` is a table with three rows in two commits. Each statement ran on a table of its own.

| Statement on an existing table | Spark | RePark today | Target |
|---|---|---|---|
| `SELECT`, `count(*)`, join of two tables, partition filter | the rows | not found | as Spark |
| `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `INSERT OVERWRITE`, `TRUNCATE` | commits the next version | not found | as Spark |
| `ALTER TABLE` add column, set property, add partition field, create branch | commits | not found | as Spark |
| `DESCRIBE TABLE`, `DESCRIBE TABLE EXTENDED`, `SHOW CREATE TABLE`, `SHOW TBLPROPERTIES` | answers | not found | as Spark |
| `CALL` rollback, expire, rewrite data files | answers | not found | as Spark |
| `spark.table`, `read.load("hc.ns.t")`, `writeTo` append, overwrite and replace, `saveAsTable` | answers | not found | as Spark |
| Metadata tables, `VERSION AS OF`, branch read and write | answers | not found | as Spark |
| `USE hc.ns`, then `SELECT * FROM t` | the rows | schema not found | as Spark |
| `CREATE TABLE` of a name on disk | already exists | creates nothing, namespace not found | as Spark |
| `CREATE TABLE IF NOT EXISTS`, `CREATE OR REPLACE … AS SELECT` of a name on disk | keeps it, replaces it | namespace not found | as Spark |
| `read.load("<warehouse>/ns/t")` | the rows | the rows | unchanged |
| `ALTER TABLE … RENAME` | "Cannot rename Hadoop tables" | the same | unchanged |

## Listing

| Statement | Spark | RePark today | Target |
|---|---|---|---|
| `SHOW NAMESPACES IN hc` | every directory in the warehouse that is not a table, hidden ones included | empty | as Spark |
| `SHOW TABLES IN hc.ns` | every directory with a `*.metadata.json` file in `metadata/` | schema not found | as Spark, see [differences](#where-repark-does-not-follow-spark) |
| `LIKE` on both, `listTables`, `tableExists`, `databaseExists`, `getTable`, `listColumns` | answers | empty or false | as Spark |
| `SHOW TABLES IN` a missing namespace | "Namespace does not exist" | schema not found | unchanged |
| `DESCRIBE NAMESPACE hc.ns` | name and `Location` `<warehouse>/ns` | schema not found | as Spark |
| `SHOW NAMESPACES IN hc.a`, `SHOW TABLES IN hc.a.b`, `SELECT * FROM hc.a.b.t` | nested namespaces work | refused, [NS-2](../spark-sql-iceberg-parity.md) | stays refused |
| Warehouse directory missing | `SHOW NAMESPACES` fails, `CREATE TABLE` creates it | empty | empty, then created on the first write |

## Two sessions

Session B was open before session A made the change. Spark was measured with its table cache on, which
is the default, and off (`cache-enabled=false`).

| A does, then B | Spark, cache on | Spark, cache off | RePark today | Target |
|---|---|---|---|---|
| creates a namespace or table, B lists or reads | sees it | sees it | does not | sees it |
| inserts, B reads at once | **the old rows** | the new rows | not found | the new rows |
| inserts, B reads after 33 idle seconds | the new rows | the new rows | not found | the new rows |
| inserts, B runs `REFRESH TABLE` and reads | the new rows | the new rows | not found | the new rows |
| inserts, B inserts or deletes | both commits stand | both stand | not found | both stand |
| adds a column, B reads and describes | **the old schema** | the new schema | not found | the new schema |
| drops the table, B lists | gone | gone | not found | gone |
| drops the table, B reads | **an error about a missing manifest file** | table not found | not found | table not found |
| drops and creates the table again, B reads | **the same error** | the new rows | not found | the new rows |
| drops the namespace, B lists | gone | gone | not found | gone |
| commits while B holds a DataFrame that it already collected | B's frame keeps its rows, a new frame has them too | the frame keeps its rows, a new frame is current | not found | as cache off |

**Freshness.** Spark's cache is a client setting, not a property of the catalog. With it on, B can read
30 seconds of old rows, fail on files that no longer exist, and report an old schema. Its writes are
safe only because a commit reads the table again. RePark follows Spark with the cache off: each
statement finds the newest version on disk. The price is a few file-system calls for one table.

## Concurrent writers

Two Spark processes inserted into one table at the same time: 30, 250 and 250 rows each, 1,060
statements. 1,055 committed and 5 failed with `CommitFailedException: Version N already exists`. Every
committed row was there and no failed one was. Spark checks that the file is absent and then renames.
Its local file system also refuses a rename onto an existing file.

RePark publishes `vN.metadata.json` with a hard link, which the file system refuses if the name exists.
That stays the only judge.

## Damaged directories

| State of `<table>/metadata` | Spark reads | Spark writes | Target |
|---|---|---|---|
| Version hint missing, empty or not a number | the highest `vN` | next version, repairs the hint | as Spark |
| A directory in place of the version hint | the highest `vN` | next version, replaces the directory | as Spark, but the directory stays and each lookup lists `metadata/` |
| Hint `3` with a trailing newline | v3 | as above | as Spark |
| Hint behind the files | walks to the newest | next version | as Spark |
| Hint names a version that does not exist, or a negative one | refuses, "Metadata file for version 9 is missing" | refuses | as Spark |
| Left-over staging file of either engine | ignores it | next version | as Spark |
| `v4.metadata.json` truncated or empty | refuses | refuses | as Spark |
| `v3.gz.metadata.json` | reads it | next version | as Spark |
| `v0.metadata.json` with hint `0` | walks to the newest | next version | as Spark |
| Gap: `v1` and `v3` exist, hint `1` | v1 | **writes `v2`. The next read finds `v3`, so the committed row is gone** | read as Spark, refuse the write |
| Gap: `v2` and `v5` exist, hint `2` | v2 | writes `v3`. The commit after that writes `v4` and is lost the same way | read as Spark, refuse the write that would touch the gap |
| Hint only, no metadata file | refuses | refuses | as Spark |
| `metadata/` empty or absent, plain directory, plain file, dangling link | table not found | table not found | as Spark |
| Only `00001-<uuid>.metadata.json` names | lists the table, then "not found" | not found | not found, and not listed |
| Table directory renamed | finds it, then fails on the old file paths | fails | as Spark |
| Symbolic link to a table | reads and lists it | — | as Spark |

Names are case-sensitive on both engines: `hc.ns.SELECT` does not find `select`, and `casename` can exist
next to `CaseName`. Names with a space, a dot, a percent sign or an accent work.

## Namespaces and creation

| Statement | Spark | RePark today | Target |
|---|---|---|---|
| `CREATE NAMESPACE hc.n` | creates the directory | memory only | as Spark |
| `CREATE NAMESPACE` with a comment, properties or a location | "Cannot create namespace n: metadata is not supported" | accepts, in memory | as Spark |
| `ALTER NAMESPACE … SET DBPROPERTIES` | "setProperties is not supported" | accepts, in memory | as Spark |
| `CREATE TABLE … LOCATION '<elsewhere>'` | "Cannot set a custom location for a path-based table" | accepts | as Spark |
| `DROP NAMESPACE` with a table or any other content | "Namespace n is not empty", `CASCADE` too | the same for tables | as Spark, see below |
| `CREATE TABLE hc.absent.t` | creates the namespace too | namespace not found | unchanged |
| `CREATE VIEW hc.n.v` | not supported | works for the session | unchanged |
| `CREATE TABLE` through RePark's native SQL door | — | writes to `<warehouse>/repark_ansi_ctas/hc/n/t` | `<warehouse>/n/t`, where the other sessions look |

## `DROP TABLE`

Measured, not changed here. Whether RePark should delete a directory is the owner's decision. The
owner decided the same day to follow Spark:
[drop-table-local-2026-12-22.md](drop-table-local-2026-12-22.md). The rest of this document describes
the state before that change.

| After | Spark | RePark today |
|---|---|---|
| `DROP TABLE`, with or without `PURGE` | removes the table directory | without `PURGE`: removes `vN.metadata.json` and the hint, keeps data files, manifests and manifest lists |
| | | with `PURGE`: removes every file the table reached, keeps the empty `data/` and `metadata/` |
| `SHOW TABLES` | gone | gone |
| Spark's view of what RePark leaves | | `SHOW NAMESPACES IN hc.ns` lists the left-over directory as a namespace, and `DROP NAMESPACE hc.ns` refuses |
| `CREATE TABLE` of the same name | works | works, on both engines |

## Design

**Where a table is found.** A new catalog, `HadoopCatalog` in `crates/repark-iceberg`, keeps no table
in memory. Each call on a name goes to `<warehouse>/<namespace>/<table>/metadata`. Nothing is listed when
the catalog is registered.

**What a lookup costs.** For one name: read the hint, check that its file exists, check for the next
version, and read the file's identity. Only a missing or unreadable hint lists that table's `metadata`
directory. No lookup lists the namespace or the warehouse. The DataFusion provider asks the catalog by
name too, where the other catalogs take a list of names when they register.

`CALL remove_orphan_files` is the exception. Before it deletes anything it loads every table of the
catalog, to see that no other table keeps files under the swept path. That check existed. It now covers
the whole warehouse, and a table that does not load stops the call.

**What is cached.** Parsed metadata, footers and manifests, in the session caches that exist already.
Hadoop names repeat after a drop, so the entry of a metadata file carries the file's inode, size and
modification time. Another file under the same name is another entry. There is no time limit, because
nothing is served without looking at the disk.

**Commits.** The next version is one exclusive create of `vN+1.metadata.json`, by the same call as
before. The loser gets the same retryable conflict and tries again on the winner's table. Two details
matter once another session can look at the directory:

- The hint is written to a temporary file and renamed. Two sessions that write `9` and `10` into one open
  file can leave `90`, and a hint that names a missing version makes the table unreadable.
- `CREATE OR REPLACE … AS SELECT` with writer options staged its metadata as version N+2 and left N+1
  free. If another session commits N+1, its next reader walks on to the staged file and the commit is
  gone. The staged file now has a name that is no version, like the one of a new table. The publish
  takes N+1 with the exclusive create and removes the staged file. This statement no longer leaves a
  gap in the version numbers.

If two sessions create one name at the same time, one of them wins. `IF NOT EXISTS` passes in both.

`register_table` writes the given metadata as version 1 of the new name, as Spark does, so that other
sessions see it. A name that is on disk already is refused. A script that reopened its own table with
`register_table` no longer needs to.

**Remote warehouses.** With an `s3://` warehouse the type keeps the memory catalog. It could not be
tested here, and object stores need another commit rule.

**Other types.** `memory`, an in-memory `catalog-impl` and `metadata-naming=uuid` keep the memory catalog.

## Where RePark does not follow Spark

| Case | Spark | RePark | Reason |
|---|---|---|---|
| Table cache | old rows for up to 30 seconds | newest version | see Freshness |
| Write into a version gap | loses the commit | refuses | silent data loss |
| Names with `/`, `\` or `..` | `` hc.ns.`../ns2/t` `` reads a table outside the namespace, and `CREATE TABLE` writes outside the warehouse | refuses | the name leaves the warehouse |
| `SHOW TABLES` | lists directories that it cannot read by name | lists what a read by name finds | a staged create has such a file for a moment |
| Left-over directory of a dropped table | a namespace | not a namespace | RePark's `DROP TABLE` leaves it |
| `DROP NAMESPACE` with only empty directories | refuses | drops them | `DROP TABLE … PURGE` leaves them |
| `listTables` with one damaged table in the namespace | fails | lists the names | a list reads no table |
| `CREATE TABLE` in a missing namespace | creates the namespace | refuses | unchanged, and it protects against a misspelled name |
| Nested namespaces | supported | refused, NS-2 | open card, owner ruling C-2 |
| Views | refused | session only | unchanged |

## Results

Measured December 22, 2026 on the hosted wheel of `dbcfb211f`, SHA-256
`10d3e8f34a546556f7e3dce14314fde32c537e62e0a8e5628af8e68fad5107f2`. The matrix, the golden check, the
safety suite and the two-process runs were repeated on the wheel of `e8c6ffc32`, with the same verdicts and
no lost row.

| Check | Before | After |
|---|---|---|
| 67 new `local` cells of the parity matrix, Spark's answers equal in two fresh JVMs | 3 EQUAL | 61 EQUAL, 6 refused with a registered reason |
| 896 older cells | — | none moved |
| Golden metadata, exact level | equal | equal |
| Safety suite | 923 of 923 | 923 of 923, no verdict moved |
| Session B against Spark with the cache off, 22 steps | nothing found | equal, except `DROP NAMESPACE` after a plain `DROP TABLE` |

The new cells are 31 statements by name in a session that did not create the table, 6 lists, 6 cells with
two open sessions, 20 damaged directories and 4 creations. Spark's second session has its table cache off.
A refusal is recorded as its reason, such as `refused: not found`, because the texts differ between the
engines. `CREATE NAMESPACE` and `DROP NAMESPACE` are recorded as `done`, because RePark's result frame for
them has one empty row and Spark's has none. The refused cells are `LC-ESCAPE`, `LC-DAMAGED-GAP-WRITE`
and `LC-ABSENT-NAMESPACE` under `HADOOP-LOCAL-DISCOVERY-1` and the three `LC-NESTED-*` under `NS-2`.

| Two processes on one table | Statements | Committed | Refused | Lost |
|---|---:|---:|---:|---:|
| RePark and RePark, `INSERT` | 400 | 395 | 5 | 0 |
| RePark and RePark, `DELETE` of rows in shared files | 400 | 283 | 117 | 0 |
| RePark and RePark, `UPDATE` of rows in shared files | 400 | 293 | 107 | 0 |
| RePark and Spark, `INSERT` | 500 | 496 | 4 | 0 |
| RePark and Spark, `DELETE` of rows in shared files | 500 | 474 | 26 | 0 |

No refused statement left a change. The refusals are version conflicts after the last retry, or
"Found conflicting files" when the other process rewrote the file that holds the row.

In a namespace with 5,001 tables, beside 2,000 other namespaces, six reads of one table opened no
directory of the warehouse for listing. `SHOW TABLES` opened one.

A commit that races with a `DROP TABLE` of another session can bring the table back, because no lock spans
the two.
