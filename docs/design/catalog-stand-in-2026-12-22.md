# Glue and S3 Tables on the local stand-in

Written December 22, 2026. Section 1 was measured before the stand-in was extended.

The Iceberg parity matrix runs on local catalogs. This document says what happens when the same cells
run through RePark's real Glue and S3 Tables clients against a small service on loopback, the *stand-in*
(`python/repark/tests/iceberg/`). It does not prove equality with Spark on AWS. Only the
`aws-acceptance` workflow measures AWS.

## 1. Before: the matrix on the stand-in of pull request #1657

Base commit `af4b486b4`, its `ci` profile wheel, all 963 cells, one session for each catalog. *Equal*
means the same answer as RePark on the local catalog: the same observations, or the same error type,
condition and text with ids and times masked. *Stopped* means that the stand-in lacks what the cell
needs.

| Catalog | Equal | Different | Stopped |
|---|---:|---:|---:|
| S3 Tables | 814 | 129 | 20 |
| Glue | 24 | 4 | 935 |

| Family | Cells | S3 Tables: equal, different, stopped | Glue: equal, different, stopped |
|---|---:|---|---|
| codec | 9 | 2, 7, 0 | 0, 0, 9 |
| ddl | 190 | 176, 9, 5 | 6, 0, 184 |
| deep | 42 | 42, 0, 0 | 0, 0, 42 |
| dfmerge | 8 | 8, 0, 0 | 0, 0, 8 |
| edge | 21 | 21, 0, 0 | 1, 0, 20 |
| extra | 26 | 24, 2, 0 | 0, 0, 26 |
| local | 67 | 9, 55, 3 | 0, 1, 66 |
| misc | 25 | 16, 9, 0 | 1, 0, 24 |
| proc | 118 | 90, 21, 7 | 2, 0, 116 |
| props | 98 | 92, 6, 0 | 10, 3, 85 |
| read | 141 | 130, 11, 0 | 0, 0, 141 |
| v3 | 54 | 51, 2, 1 | 0, 0, 54 |
| write | 164 | 153, 7, 4 | 4, 0, 160 |

What stopped a cell:

| Client | Sent | Answer of the stand-in | Cells |
|---|---|---|---:|
| S3 Tables | `RenameTable` (`PUT /tables/…/rename`) | not modelled | 3 |
| S3 Tables | `ListObjectsV2` | no `IsTruncated`: the storage client asks for the next page forever | 15 |
| S3 Tables | `PutObject` with `If-None-Match` | the condition is ignored | 2 |
| Glue | `GetDatabase` | no `LocationUri`: RePark refuses every create in the database | 911 |
| Glue | `CreateDatabase` | not modelled | 15 |
| Glue | `CreateTable` | not modelled | 3 |
| Glue | `DeleteTable` | not modelled | 1 |
| Glue | `ListObjectsV2` | as above | 5 |

A second Glue run put a `LocationUri` into the database by hand. It stopped at `CreateTable` in 919
cells, so the operations a Glue client sends after a create are only visible once the stand-in answers
it. Section 2 has the full list.

Two properties of the stand-in changed the measurement:

- Each reply left in two writes, headers and body. With the delayed acknowledgement of TCP that costs
  41 ms for each request. The measurement switched the delay off.
- The endless listing makes `REPLACE TABLE … AS SELECT` hang. The measurement closed the page and
  counted the cell as stopped.

## 2. What the stand-in models

`_fake_table_service.py` is unchanged. `_stand_in.py` holds `StandIn`, a `FakeTableService` with the same
`refuse`, `allow`, `take_calls`, `url`, `close` and `catalog_settings`. Three modules beside it hold the S3
Tables API, the Glue API and object storage. Objects are files in a directory, so a test can place a file or
set its age.

A request that the model does not know is answered with 501 or a not-found error, and it is recorded in
`unknown`. So is a crash of the stand-in. A cell with such a request gets the verdict STAND-IN-GAP.

*Model* in the source column means the service model in the SDK crate that `Cargo.lock` pins:
`aws-sdk-s3tables` 1.76.0 and `aws-sdk-glue` 1.182.0. It gives the shapes, the required members and the
error names. *Client* means the source of the storage client, `opendal` 0.55.0. **Assumed** means that
neither the repository nor a model says how the real service behaves.

### S3 Tables

| Operation | Behaviour | Source |
|---|---|---|
| all | JSON over REST, the error name in `x-amzn-ErrorType` | model |
| all | HTTP status 400, 403, 404, 409 or 429 for each error name | assumed |
| all | `AccessDeniedException` for a refused action | [the nightly run](unlistable-namespace.md) |
| all | one table bucket, which every ARN names, so the namespaces of a bucket the role has no statement for are listed | assumed; live cell exists, not yet run |
| all | no table bucket is absent, for the same reason; the model has `NotFoundException` | assumed; live cell exists, not yet run |
| `ListNamespaces`, `ListTables` | pages with `continuationToken` | model |
| the same | 100 entries on a page, ordered by name | assumed |
| `CreateNamespace` | takes a name and nothing else | model |
| the same | `ConflictException` when the name exists | model has the error, the case is assumed |
| `GetNamespace` | `NotFoundException` when absent | model |
| `DeleteNamespace` | `ConflictException` while a table is in it | model has the error, the case is assumed |
| `CreateTable` | takes no location, returns `versionToken`; `GetTable` returns `warehouseLocation` | model |
| the same | the location is a bucket of its own, `s3://<id>--table-s3` | [registry](../spark-sql-iceberg-parity.md) row ORPHAN-S3TABLES-1, measured |
| the same | a name is `[a-z0-9][a-z0-9_]*`, otherwise `BadRequestException` | assumed; live cell exists, not yet run |
| `UpdateTableMetadataLocation` | `ConflictException` for a stale `versionToken`, a new token for each update | model; the client's `commit_transport.rs` |
| `CreateTable`, `UpdateTableMetadataLocation` | the tokens are the stand-in's own, `token-<n>` from one counter, so a table created again carries no token of the dropped one | assumed; live cell exists, not yet run |
| the same | the location must be under the table's warehouse | [registry](../spark-sql-iceberg-parity.md) row S3T-1 |
| the same | the file must exist, and the text of the refusal | assumed |
| `RenameTable` | moves the entry, `ConflictException` when the target exists | model has the error, the case is assumed |
| `DeleteTable` | `NotFoundException` when absent | model |
| the same | the table's objects go with it | assumed; live cell exists, not yet run |

### Glue

| Operation | Behaviour | Source |
|---|---|---|
| all | JSON 1.1 with `X-Amz-Target`, the error name in `__type` | model |
| all | HTTP status 400 for every refusal | assumed |
| all | `InvalidInputException` when a required member is missing | model |
| `CreateDatabase`, `UpdateDatabase` | keeps `Description`, `LocationUri` and `Parameters`; an update replaces them | model |
| `CreateDatabase`, `CreateTable` | `AlreadyExistsException` when the name exists | model |
| the same | a name is stored in lower case | model |
| all lookups | a name is folded to lower case | assumed: the model says only that the name is lower case; live cell exists, not yet run |
| `GetDatabase`, `GetTable`, `GetTables`, `DeleteTable` | `EntityNotFoundException` when absent | model |
| `GetDatabases`, `GetTables` | pages with `NextToken` | model |
| the same | 100 entries on a page, ordered by name | assumed |
| `DeleteDatabase` | removes a database that has tables | model |
| `UpdateTable` | `ConcurrentModificationException` for a stale `VersionId`; `TableInput` replaces the entry | model; the client's `commit_transport.rs` |
| the same | versions count up from 0, one for each commit, and a table created again under a dropped one's name starts again at 0 | assumed; live cell exists, not yet run |
| the same | without a `VersionId` the update is taken | assumed |
| `CreateTable`, `UpdateTable` | every column type and comment that a client sends is taken | assumed |

### Object storage

| Request | Behaviour | Source |
|---|---|---|
| `PutObject` | overwrites in a warehouse bucket | measured, [ledger AWS-ACCEPT-REPLACE-1](../../task/ledgers/staging/aws-accept-replace-1-ledger.md) |
| the same | 412 for an existing key in a table bucket | measured, the same ledger and [fork-sync.md](../fork-sync.md), RP-55 |
| `PutObject`, `If-None-Match: *` | 412 `PreconditionFailed` for an existing key | client |
| `PutObject`, `aws-chunked` | the framing of the Java SDK is removed; RePark does not send it | the request header |
| `GetObject` | whole, `bytes=a-b`, `bytes=a-` and `bytes=-n`; 416 past the end; 404 `NoSuchKey` | client |
| `HeadObject` | length, tag and time | client |
| `DeleteObject` | 204, also for an absent key | assumed |
| `DeleteObject` in a table bucket | allowed | measured, run 33333274383 in [tier2-aws.md](../tier2-aws.md) |
| `DeleteObjects` | removes each named key. No client sent it in these runs | client |
| `ListObjectsV2` | prefix, delimiter, `start-after`, pages of 1,000 with `IsTruncated` | client |
| `ListObjectsV2` in a table bucket | 405 `MethodNotAllowed` | [registry](../spark-sql-iceberg-parity.md) row ORPHAN-S3TABLES-1, measured |
| any request | 403 without a signature. The signature itself is not checked | assumed |

The wheel sends no multipart upload in the matrix, nor for a data file of 18 MB, so none is modelled.

**What the model leaves out:** the maintenance commits that S3 Tables makes on its own, throttling, lost
replies, server errors, IAM beyond a refused action, the service limits and the time that a change needs to
become visible. The real error texts differ from the ones here.

### What each client sent for the 963 cells

| S3 Tables client | Requests | Glue client | Requests |
|---|---:|---|---:|
| `GetTable` | 31,890 | `GetTable` | 30,410 |
| `GetNamespace` | 5,540 | `GetDatabase` | 5,560 |
| `ListTables` | 3,305 | `GetTables` | 3,186 |
| `UpdateTableMetadataLocation` | 3,068 | `UpdateTable` | 2,132 |
| `CreateTable` | 928 | `CreateTable` | 931 |
| `DeleteTable` | 915 | `DeleteTable` | 922 |
| `ListNamespaces` | 140 | `GetDatabases` | 143 |
| `CreateNamespace` | 21 | `CreateDatabase` | 20 |
| `DeleteNamespace` | 3 | `DeleteDatabase` | 3 |
| `RenameTable` | 3 | `UpdateDatabase` | 2 |

## 3. After: the matrix on both catalogs

The runner has a catalog choice:

```bash
export PYTHONPATH=<package>:python/repark-parity/src
python -m repark_parity.icematrix run --engine repark --catalog stand-in-glue --families ddl --out glue.jsonl --root <scratch>
python -m repark_parity.icematrix run --engine repark --families ddl --out local.jsonl --root <scratch>
python -m repark_parity.icematrix judge --catalog stand-in-glue --local local.jsonl --service glue.jsonl
```

`local` is the default and unchanged. On a stand-in, `sc` and `hc` are two catalogs of the same service, the
namespace `ns` has a location on Glue, and the path that a cell writes to is a path in the warehouse bucket.
The AWS clients get fake credentials. A client without an endpoint of its own falls back to the
stand-in, under another host name, and the run records which cell did that. `REPARK_CONFIG` is the empty
string, so RePark reads no `repark.toml` and a developer's file names no catalog in the run.

| Verdict | Meaning | Glue | S3 Tables |
|---|---|---:|---:|
| EQUAL | the answer of RePark on the local catalog, which is Spark's recorded answer | 819 | 802 |
| CATALOG-DIFFERENCE | differs as the register says, for a reason of the service | 45 | 63 |
| NOT-APPLICABLE | about the local disk, or about another catalog. Not run | 33 | 33 |
| DIFFERENT | the local answer, and not Spark's: the local matrix's own differences | 18 | 18 |
| DIFFERENT | a finding of section 4 | 48 | 47 |
| STAND-IN-GAP | the stand-in had no answer | 0 | 0 |

The counts are from the wheel of staging commit `1a12972f9` (#1654). 837 cells on Glue and 820 on S3 Tables
give the local answer. Before, it was 24 and 814.

| Family | Cells | Glue: equal, catalog, not applicable, different | S3 Tables: the same |
|---|---:|---|---|
| codec | 9 | 7, 0, 0, 2 | 9, 0, 0, 0 |
| ddl | 190 | 181, 1, 0, 8 | 175, 7, 0, 8 |
| deep | 42 | 42, 0, 0, 0 | 42, 0, 0, 0 |
| dfmerge | 8 | 8, 0, 0, 0 | 8, 0, 0, 0 |
| edge | 21 | 21, 0, 0, 0 | 20, 1, 0, 0 |
| extra | 26 | 24, 0, 0, 2 | 24, 0, 0, 2 |
| local | 67 | 6, 30, 26, 5 | 7, 30, 26, 4 |
| misc | 25 | 16, 0, 0, 9 | 16, 0, 0, 9 |
| proc | 118 | 98, 14, 0, 6 | 90, 20, 0, 8 |
| props | 98 | 91, 0, 6, 1 | 89, 2, 6, 1 |
| read | 141 | 130, 0, 0, 11 | 129, 1, 0, 11 |
| v3 | 54 | 39, 0, 0, 15 | 39, 0, 0, 15 |
| write | 164 | 156, 0, 1, 7 | 154, 2, 1, 7 |

**The register** is
[services.json](../../python/repark-parity/src/repark_parity/icematrix/data/services.json). Each entry names
its cells, the reason, the evidence and the exact answer that it covers: words that the refusal must
contain, the observations that differ, or a rule that masks an address. Everything else in the cell is
still compared. A cell that stops to fit its entry is DIFFERENT, and so is a cell that has become equal.

Refusals compare by type, condition and text, with ids, times and random file names masked. File counts
(`layout.`) never decide, as in the local matrix.

Two entries rest on an assumption alone: `names-refused` (3 cells) and `drop-removes-files` (1 cell), both
on S3 Tables.

## 4. Findings

[Section 8](#8-the-findings-fixed-on-2026-12-23) says which of these are fixed since, and how.

Each is a DIFFERENT cell on a service. None is fixed here. Each has a reproduction in
`python/repark/tests/iceberg/test_catalog_findings.py`, marked as a strict expected failure: when the
product changes, the test fails until the finding is removed. `sc` is the service catalog, and `sc.ns.t` has
one `INT` column `id`.

| Finding | Catalog | Statement | RePark | On the local catalog |
|---|---|---|---|---|
| SVC-BRANCH-NAME, 25 cells | both | `INSERT INTO sc.ns.t.branch_b VALUES (2)`, also `UPDATE` and `MERGE` | Glue: `Invalid database name: ["ns", "t"]`. S3 Tables: `GetTable` with the namespace `ns␟t`, `NotFoundException` | the branch is written |
| SVC-VIEW-REFUSAL, 13 cells | both | `CREATE VIEW sc.ns.v AS SELECT 1 AS id` | `cannot create view: the catalog warehouse is empty` | the view is made. The ruling for these catalogs: `Creating a view is not supported by catalog: sc` |
| SVC-GLUE-NO-LOCATION, 7 cells | Glue | `CREATE NAMESPACE sc.plain`, then `CREATE TABLE sc.plain.t (id INT) USING iceberg` | `cannot resolve a storage location`, although the catalog has a warehouse | the table is made |
| SVC-NOT-FOUND, 1 and 3 cells | both | `DROP TABLE sc.ns.gone` | `PySparkException` with the SDK's debug text | `TABLE_OR_VIEW_NOT_FOUND` |
| SVC-PATH-REWRITE-TWICE, 2 cells | S3 Tables | two `INSERT`s, then `CALL sc.system.rewrite_table_path(…)` without `staging_location` | 412: a manifest that two snapshots share is staged twice, and a table bucket takes a key once | answers |
| SVC-NAMESPACE-PROPERTIES, 2 cells | S3 Tables | `CREATE NAMESPACE sc.told COMMENT 'why' LOCATION 's3://…'` | succeeds and keeps neither | kept, or refused on a Hadoop catalog |
| SVC-OTHER-SESSION-NAMESPACE, 1 cell | S3 Tables | an open session reads a table in a namespace that another session has created since | `not found`, although `SHOW TABLES` lists it | the Hadoop catalog finds it |
| SVC-SELF-READ-ORDER, 1 cell | both | `INSERT INTO t SELECT … FROM t`, format version 3 | the new rows get their `_row_id` in an order that changes from run to run | one order, in every run |
| SVC-PATH-LOAD-SETTINGS, no cell | both | `spark.read.format("iceberg").load("s3://…")` | ignores the session's `fs.s3a.*` settings and uses the default endpoint and credentials | — |

- `DELETE FROM sc.ns.t.branch_b` and every read of a branch work.
- Pull request #1664 resolves a table by name and fixed two findings. SVC-GLUE-NAMES: Glue finds the table
  by any spelling of its name, and the cell is the difference `glue-names-lower-case`, because Spark refuses
  the name at `CREATE`. SVC-OTHER-SESSION-TABLE: an open session finds a table that another session created
  in a namespace it knew at start. Both reproductions now pass as plain tests. What is left is
  SVC-OTHER-SESSION-NAMESPACE: the session resolves the namespaces it listed at start, so a namespace created
  later is not found until a refresh. Its cell on Glue stops earlier, at SVC-GLUE-NO-LOCATION, so the
  reproduction runs on S3 Tables. [catalog-requests-2026-12-22.md](catalog-requests-2026-12-22.md) has the
  measurements.
- SVC-SELF-READ-ORDER has no reproduction test, because one run can answer either way. The matrix compares
  its rows without the order. Spark's own recordings vary in the same way. Whether ruling C-5 covers the
  cell is the owner's decision.
- One more order changed from run to run on the base commit, on every catalog: `V3-RL-UPGRADE-UPDATE`, an
  `UPDATE` after an upgrade from version 2 to 3. Since #1654 it is the same in every run (540 of 540). It
  still differs from Spark, as the local matrix records.
- SVC-BRANCH-NAME on Glue comes from RePark's own client before any request. It does not depend on the
  model. On S3 Tables any refusal of the unknown namespace gives the same result.

## 5. Spark on the stand-in

Spark 4.1.2 with the Iceberg 1.11.0 runtime and its Glue catalog runs on the stand-in. The AWS bundle is
`iceberg-aws-bundle-1.11.0.jar` from Maven Central, SHA-256
`38f01da7e96850cdd05e6616d758b77b43314b712a8808e3f9a824d56976162f`. The runner takes both jars:
`run --engine spark --catalog stand-in-glue --iceberg-jar RUNTIME,BUNDLE`.

All 930 applicable cells ran, in 13 minutes. The stand-in answered every request. 890 cells give the answer
that Spark gave on its local catalogs, or refuse as it did there. The other 40:

| Cells | Why |
|---:|---|
| 15 | the run has no Hadoop file system for `s3://`: `remove_orphan_files`, `add_files`, loads by path, one stream |
| 12 | `Creating a view is not supported by catalog: sc`, and `Replacing …` |
| 3 | `Invalid table identifier`: a capital, a space or a hyphen in the name |
| 7 | rules of the Hadoop catalog and nested namespaces, which Glue does not share |
| 3 | the user name of the sandbox and object numbers in an error text |

This supports the model, because Iceberg's Java client accepts its answers. It is not a measurement of
Glue. 84 answers are stored as
`python/repark-parity/src/repark_parity/icematrix/data/spark-stand-in-glue.jsonl.gz`. They settle these
points:

| Point | Spark on the stand-in |
|---|---|
| a table in a database without a location | under `<warehouse>/<database>.db/<table>` |
| `INSERT`, `UPDATE` and `MERGE` on `t.branch_b` | write the branch |
| `DROP TABLE` of a missing table | `TABLE_OR_VIEW_NOT_FOUND` |
| `CREATE TABLE` in a missing database | the service's `EntityNotFoundException`, as RePark |
| a table that another session created | found |
| names of metadata files | `<N>-<uuid>.metadata.json`, as RePark |

Iceberg has no S3 Tables catalog in these jars, so there is no such run for S3 Tables.

## 6. On every pull request

The facade suite runs the whole matrix on three catalogs: the local one, Glue and S3 Tables. The five
`test_catalog_matrix_*.py` files are in five shards. `test_stand_in.py` tests the stand-in through the real
clients: a stale commit, refused changes, listings of several pages. No workflow changed. All of it takes
2 min 8 s to 2 min 9 s with four workers on four processors (three runs), and up to 3 min 25 s when a build
runs on the same processors.

A failure names the catalog, the cell and what differs. If a change is meant to alter an answer on every
catalog, these tests stay green, because the local answer is computed in the same run. A change that alters
one catalog fails until the product, or the entry in the register, is corrected.

The three catalogs keep their files in `/dev/shm` where it exists. On a disk the local catalogs wait for
`fsync`.

## 7. What this does not prove

- **It is not AWS.** The stand-in follows a model and a list of assumptions. Only the `aws-acceptance`
  workflow shows that the real services answer in this way.
- The assumptions that matter most, and that one live cell each could settle: the names that S3 Tables takes,
  what `DROP TABLE` leaves in a table bucket, the refusal for an unknown namespace, and how Glue looks up a
  name with capitals. Three of them now have a live cell, not yet run: the `stand-in-assumptions` leg of
  [tier2-aws.md](../tier2-aws.md#9-the-stand-in-assumptions-leg-dispatch-only). The unknown namespace has none.
  Four more have one in the same leg, not yet run: the versions of a Glue table created again, the version
  tokens of S3 Tables, and what S3 Tables answers for a table bucket the role has no statement for and for one
  that does not exist.
- One writer. The conflict test has two commits, not a race.

## 8. The findings fixed on 2026-12-23

Seven findings of section 4 are fixed, and the owner's ruling on SVC-SELF-READ-ORDER is recorded. One
target, a Glue name with capitals, is not done, and SVC-OTHER-SESSION-NAMESPACE is left as it was. The
counts compare the wheel of staging commit `3280b4bd8` with the wheel of this change, on the same machine and
the same stand-in.

| Verdict | Glue, before | Glue, after | S3 Tables, before | S3 Tables, after |
|---|---:|---:|---:|---:|
| EQUAL | 831 | 863 | 814 | 840 |
| CATALOG-DIFFERENCE | 46 | 59 | 63 | 82 |
| NOT-APPLICABLE | 53 | 53 | 53 | 53 |
| DIFFERENT: the local matrix's own differences | 6 | 7 | 6 | 7 |
| DIFFERENT: a finding | 47 | 1 | 47 | 1 |
| DIFFERENT that nothing explains | 0 | 0 | 0 | 0 |

The one finding left on each catalog is SVC-OTHER-SESSION-NAMESPACE. On the local catalog no cell moved: the
matrix is the one stored at `e43f0e80`, EQUAL 827, DIFFERENT 1, REFUSED-REGISTERED 16 and SPARK-CANNOT 139.

### Each finding

| Finding | Cause | Change | Before | After | Spark on the Glue stand-in |
|---|---|---|---|---|---|
| SVC-BRANCH-NAME, 25 cells | `t.branch_b` reaches the client as the table `branch_b` in the namespace `ns.t`. Glue's client refuses the two levels; S3 Tables' client joins them with U+001F and asks the service | the catalog guard answers a table whose namespace is not one level as absent, before any request, as Iceberg's Glue catalog does (`Invalid table identifier`). The resolver then takes the branch of `ns.t` | Glue: `Invalid database name: ["ns", "t"]`. S3 Tables: the SDK's `NotFoundException` | the branch is written | writes the branch |
| SVC-VIEW-REFUSAL, 13 cells | the catalog answers `FeatureUnsupported` to the view lookup, and the code went on to a view in the warehouse directory, which a service catalog does not have | that answer is the refusal | `cannot create view: the catalog warehouse is empty` | `Creating a view is not supported by catalog: sc`, and `Replacing …`: the difference `no-views` | the same text |
| SVC-GLUE-NO-LOCATION, 7 cells | the Glue catalog was registered with the policy that wants an explicit location | the policy `DatabaseUnderWarehouse`: `<warehouse>/<database>.db/<table>`, without the warehouse's trailing slash, on both doors | `cannot resolve a storage location` | the table is made there | the same location |
| SVC-NOT-FOUND, 1 and 3 cells | the vendored clients turned every service error into `Unexpected` with the SDK's debug text | the codes below become the memory catalog's errors and texts. The SDK's answer goes to a `debug` log line only | `PySparkException` with the SDK's text | `TABLE_OR_VIEW_NOT_FOUND` and the other classes of the local catalog | `TABLE_OR_VIEW_NOT_FOUND` |
| SVC-PATH-REWRITE-TWICE, 2 cells | `rewrite_table_path` staged a manifest once for each snapshot that holds it | each manifest and position delete file is staged once. Its entry keeps the snapshot that added it and its sequence numbers, as Iceberg's `RewriteTablePathUtil` does | 412 on the second write | answers: the difference `metadata-names-s3tables` | — |
| SVC-NAMESPACE-PROPERTIES, 2 cells | the vendored S3 Tables client dropped the properties | `CREATE NAMESPACE` with a property is refused before any request | succeeds and keeps neither | `UnsupportedOperationException: Cannot create namespace …: the s3tables catalog keeps no namespace properties, so property `comment` is not supported`: the difference `no-namespace-properties` | — |
| SVC-PATH-LOAD-SETTINGS, no cell | a load by path built its file IO from the defaults | it takes the session's `spark.hadoop.fs.s3a.*` endpoint, path style, region and keys | the default endpoint: 2 cells fell back to it | none falls back | — |

Iceberg has no S3 Tables catalog in Spark's jars, so S3 Tables has no Spark column. A refused `COMMENT`
names `comment`, a refused `LOCATION` names `location`.

AWS's own catalog for Spark answers the two statements otherwise. Read on 2026-12-23 in the public
source of `awslabs/s3-tables-catalog`: `S3TablesCatalog.createNamespace(namespace, metadata)` logs
the metadata and sends the name alone. Spark with that catalog therefore accepts
`CREATE NAMESPACE … COMMENT` and `… LOCATION` and keeps neither, which is what RePark did before
this change. RePark now refuses both, so that nothing a user wrote is dropped without a word. A
statement that Spark accepts is refused here; that trade was put to the owner on 2026-12-23.

The error codes and what they become:

| Service | Code | Asked for | Error |
|---|---|---|---|
| Glue | `EntityNotFoundException` | a database, or a table in it | `NamespaceNotFound`, `TableNotFound` |
| Glue | `AlreadyExistsException` | a new database or table | `NamespaceAlreadyExists`, `TableAlreadyExists` |
| S3 Tables | `NotFoundException` | a namespace, or a table in it | `NamespaceNotFound`, `TableNotFound` |
| S3 Tables | `ConflictException` | a new namespace or table, a rename, or `DeleteNamespace` | `NamespaceAlreadyExists`, `TableAlreadyExists`, `NamespaceNotEmpty` |

Any other code keeps the old error. `DROP TABLE` answers `TableNotFound` when its pointer read finds no table.

### SVC-SELF-READ-ORDER

The owner ruled on 2026-12-22 at about 23:07Z that the order in which `INSERT INTO t SELECT … FROM t` hands
out `_row_id` does not decide, as C-5 records in
[the v1.5.0 remainder](../../task/roadmap/mid-term/v1-5-0-remainder-spec-2026-09-23.md). On Glue 22 of 25 runs
gave one order and 3 the other. `L-CTAS-SOURCE` is EQUAL by the existing rule that compares row ids without
their order, and the entry is gone. The local catalog gave one order in 25 of 25 runs of the cell.

### Not done: a Glue name with capitals

The target was to refuse at `CREATE` a Glue name that Spark refuses, with Spark's reason, and so retire
`glue-names-lower-case`. The `capitals` cell of the stand-in-assumptions leg (#1670) creates such a table on
Glue to learn how the service keeps and finds it. Refused at `CREATE`, the cell has nothing to send, so the
change stopped there. `glue-names-lower-case` stays and now holds two cells: `LC-QUOTED` and `LC-SHOW-TABLES`,
which lists `Three` as `three`.

### Cells the fixes uncovered

- `LC-CREATED` on Glue used to stop at SVC-GLUE-NO-LOCATION. It now shows SVC-OTHER-SESSION-NAMESPACE, as on
  S3 Tables: the open session does not find the table. Spark on the Glue stand-in finds it. The entry names
  both catalogs; its reproduction still runs on S3 Tables.
- `LC-ABSENT-NAMESPACE` refuses as on the local catalog, where the local matrix records it as a difference
  from Spark. Spark on the Glue stand-in gives the SDK's `EntityNotFoundException`.
- `LC-BRANCH` now writes the branch, then stops at the Hadoop version files, as the other cells of
  `hadoop-files` do.
- `LC-CREATE-NAMESPACE` on S3 Tables refuses the properties as the local catalog does. Only the directory
  differs (`hadoop-rules-s3tables`).
- `D-NS-LOCATION` on S3 Tables was EQUAL by chance, because the dropped location left nothing to see. It is
  now refused by name.
- `P-REGISTER-TABLE-EXISTS-ERR` on Glue is EQUAL, and the difference `service-wording` is gone. So is
  `absent-database`.

### Requests

Every statement of the table in [catalog-requests-2026-12-22.md](catalog-requests-2026-12-22.md#after)
sends as many requests as before, on both doors and both services. What changed:

| Statement, Spark door | S3 Tables | Glue |
|---|---|---|
| `SELECT * FROM t.snapshots`, `t.history` | 3 → 2: the `GetTable` of `ns␟t` is gone | 2 → 2 |
| `INSERT`, `UPDATE`, `MERGE` on `t.branch_b` | 1 and an error → 4 | 0 and an error → 4 |

Over the whole matrix, the stand-ins recorded every catalog request. On the wheel of staging commit
`30bcf7903`, 662 of 19,230 requests to S3 Tables, in 409 cells, carried U+001F in a namespace. With this
change, none of 18,720 does. Glue went from 16,804 to 17,035 requests, none with U+001F before or after:
cells that stopped at SVC-BRANCH-NAME or SVC-GLUE-NO-LOCATION now run to their end.

### A candidate finding: a write that races a drop and a recreate

Not fixed. Session A starts a statement; before A commits, session B drops the table and creates it again.
The table is `sc.ns.t (id INT, v STRING)` with two rows. "Recreated" is `DROP` and `CREATE`; "recreated and
written" adds `INSERT … (100, 'b')`.

| Writer | Recreated | Recreated and written |
|---|---|---|
| Spark 4.1.2, Glue | refused: `Table UUID does not match`. The new table stays, empty | succeeds. The name points to the old table with A's change; B's table and row are lost |
| RePark, Glue, `INSERT` | succeeds, and A's row lands in the new table | as Spark |
| RePark, Glue, `UPDATE`, `DELETE`, `MERGE` | refused: `Missing required files to delete`. The new table stays | as Spark |
| RePark, S3 Tables, all four | refused with the SDK's `BadRequestException`: `The specified metadata location is not valid.` The new table stays | the same |

On Glue the stand-in restarts a recreated table's version
at its first value, so the version that A read can match the new table. Whether Glue does the same is a
question for AWS.

### What only AWS can prove

- The codes of the table above for each call, and that S3 Tables answers `ConflictException` for a namespace
  that is not empty.
- That a table under `<warehouse>/<database>.db/<table>` can be written with the job's role.
- How Glue numbers the versions of a recreated table, which decides the race above on Glue.
- What S3 Tables does with a second write of a staged key, the cause assumed for SVC-PATH-REWRITE-TWICE.
- That a load by path reaches the bucket with the `fs.s3a.*` settings of a real session.

## 9. Names resolved as the catalog has them now

SVC-OTHER-SESSION-NAMESPACE is fixed. Two answers next to it changed with it: a name that S3 Tables refuses,
and a Glue catalog without `warehouse`. The counts compare the wheel of staging commit `8b7289afb` with the
wheel of this change, on the same machine and the same stand-in.

### The cause

A session of Glue or S3 Tables lists the namespaces once, when it starts, and keeps one schema for each.
DataFusion resolves every table name through that map. A namespace missing from the map was answered as
absent without asking the catalog, unless the start list had been refused (B6). Only the session's own
`CREATE NAMESPACE`, `DROP NAMESPACE` or a refresh changes the map. Statements that ask the catalog handle
themselves, such as `UPDATE`, `DESCRIBE`, `SHOW TABLES` and `tableExists`, found the table. `SELECT`, `INSERT`,
`USE`, `spark.table`, `writeTo(...).append()` and the native door did not. The hadoop catalog asks whether
the namespace exists each time, so it found the table.

### The change

`ReparkCatalogProvider::schema` answers a name in the map as before, without a request. For a name that is
not in the map, it asks the catalog once whether the namespace exists: `GetDatabase` on Glue, `GetNamespace`
on S3 Tables. If it exists, the session adds it to the map and resolves its tables by load, like a namespace
listed at the start. If it does not, or the request fails, the answer is "not found", as before. The reason of
a failed request goes to a `debug` log line.

The question is asked on the session's own runtime, through `block_in_place`. A first version asked on a
runtime of its own, made for the question and dropped after it. The SDK kept the connection opened there in its
pool, and the next load that took it failed with `DispatchFailure … runtime dropped the dispatch task`:
38 of 120 runs of the race test below failed so, and one run hung. A runtime that is not multi-threaded, or no
runtime at all, cannot wait without stopping the requests it waits for, so there the session answers as before,
without a request. The Python sessions run on a multi-threaded runtime.

- What bounds the map: one schema per namespace that exists in the catalog and that the session has named.
- What invalidates it: what invalidated the start list. That is the session's `DROP NAMESPACE`,
  `refresh_catalog_provider`, and the refresh after the session's own DDL. A namespace that another session
  drops keeps its entry. Its tables are still resolved by load, so the next statement finds the table gone,
  as for a namespace of the start list.
- An absent namespace is not remembered. Each statement that names one asks again, because another session can
  create it at any moment.
- Two threads of one session that name the same new namespace at once can each ask once. One schema is kept:
  the entry is made under the map's lock, and the second thread takes the first one's schema
  (`threads_of_one_session_resolve_a_later_namespace_to_one_schema`).
- Two sessions have their own maps. Each asks once.

### The cases

Session A starts and reads `sc.ns.seed`. Then session B makes one change. Then A runs each statement once.
"Created" is a new namespace with a table `t` holding 1; "dropped" drops a namespace that A had read;
"recreated" drops it and creates it again with a table `t` holding 100; "known" adds a table to a namespace A
knew; "table-recreated" drops and creates again a table A had read. RePark's answers are the same on both
stand-ins in every cell, before and after. After the change, every answer of A is the answer of a session that
starts after B's change, with the same rows left and the same table UUID. Spark is Spark 4.1.2 with Iceberg
1.11.0 on the Glue stand-in, with its catalog cache off and on (30 seconds, the default).

| Row | Statement of A | Before, Glue and S3 Tables | After, Glue and S3 Tables | Local catalog | Spark, Glue, cache off | Spark, Glue, cache on |
|---|---|---|---|---|---|---|
| created | SELECT | `table … not found` | [1] | [1] | [1] | [1] |
| created | INSERT | `table … not found` | [1, 2] after | [1, 2] after | [1, 2] after | [1, 2] after |
| created | UPDATE | [10] after | [10] after | [10] after | [10] after | [10] after |
| created | DELETE | [] after | [] after | [] after | [] after | [] after |
| created | MERGE | [11, 3] after | [11, 3] after | [11, 3] after | [11, 3] after | [11, 3] after |
| created | DESCRIBE | `id int` | `id int` | `id int` | `id int` | `id int` |
| created | SHOW TABLES IN | `t` | `t` | `t` | `t` | `t` |
| created | SHOW NAMESPACES | lists it | lists it | lists it | lists it | lists it |
| created | USE | `table … not found` | [1] by the bare name | [1] by the bare name | [1] by the bare name | [1] by the bare name |
| created | CREATE TABLE t2 | made | made | made | made | made |
| created | tableExists | True | True | True | True | True |
| created | listTables | `t` | `t` | `t` | `t` | `t` |
| created | spark.table | `table … not found` | [1] | [1] | [1] | [1] |
| created | writeTo append | `table … not found` | [1, 5] after | [1, 5] after | [1, 5] after | [1, 5] after |
| created | native SELECT | `table … not found` | [1] | [1] | — | — |
| created | native INSERT | `table … not found` | [1, 6] after | [1, 6] after | — | — |
| dropped | SELECT | `table … not found` | `table … not found` | `table … not found` | `TABLE_OR_VIEW_NOT_FOUND` | [1] |
| dropped | INSERT | `table … not found` | `table … not found` | `table … not found` | `TABLE_OR_VIEW_NOT_FOUND` | `NoSuchTableException` |
| dropped | UPDATE | `TableNotFound` | `TableNotFound` | `TableNotFound` | `TABLE_OR_VIEW_NOT_FOUND` | `NoSuchTableException` |
| dropped | DELETE | `TableNotFound` | `TableNotFound` | `TableNotFound` | `TABLE_OR_VIEW_NOT_FOUND` | `NoSuchTableException` |
| dropped | MERGE | `TableNotFound` | `TableNotFound` | `TableNotFound` | `TABLE_OR_VIEW_NOT_FOUND` | `NoSuchTableException` |
| dropped | DESCRIBE | `TABLE_OR_VIEW_NOT_FOUND` | `TABLE_OR_VIEW_NOT_FOUND` | `TABLE_OR_VIEW_NOT_FOUND` | `TABLE_OR_VIEW_NOT_FOUND` | `id int` |
| dropped | SHOW TABLES IN | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `EntityNotFoundException` | `EntityNotFoundException` |
| dropped | SHOW NAMESPACES | does not list it | does not list it | does not list it | does not list it | does not list it |
| dropped | USE | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` |
| dropped | CREATE TABLE t2 | `NamespaceNotFound` | `NamespaceNotFound` | `NamespaceNotFound` | `EntityNotFoundException` | `EntityNotFoundException` |
| dropped | tableExists | False | False | False | False | True |
| dropped | listTables | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `SCHEMA_NOT_FOUND` | `EntityNotFoundException` | `EntityNotFoundException` |
| dropped | spark.table | `table … not found` | `table … not found` | `table … not found` | `TABLE_OR_VIEW_NOT_FOUND` | [1] |
| dropped | writeTo append | `TABLE_OR_VIEW_NOT_FOUND` | `TABLE_OR_VIEW_NOT_FOUND` | `TABLE_OR_VIEW_NOT_FOUND` | `TABLE_OR_VIEW_NOT_FOUND` | `NoSuchTableException` |
| dropped | native SELECT | `table … not found` | `table … not found` | `table … not found` | — | — |
| dropped | native INSERT | `table … not found` | `table … not found` | `table … not found` | — | — |
| dropped | CREATE NAMESPACE same name | done | done | done | done | done |
| recreated | SELECT | [100] | [100] | [100] | [100] | [1] |
| recreated | INSERT | [100, 2] after | [100, 2] after | [100, 2] after | [100, 2] after | `Table UUID does not match` |
| recreated | native SELECT | [100] | [100] | [100] | — | — |
| recreated | native INSERT | [100, 6] after | [100, 6] after | [100, 6] after | — | — |
| known | SELECT | [1] | [1] | [1] | [1] | [1] |
| known | INSERT | [1, 2] after | [1, 2] after | [1, 2] after | [1, 2] after | [1, 2] after |
| known | native SELECT | [1] | [1] | [1] | — | — |
| known | native INSERT | [1, 6] after | [1, 6] after | [1, 6] after | — | — |
| table-recreated | SELECT | [100] | [100] | [100] | [100] | [1] |
| table-recreated | INSERT | [100, 2] after | [100, 2] after | [100, 2] after | [100, 2] after | `Table UUID does not match` |
| table-recreated | native SELECT | [100] | [100] | [100] | — | — |
| table-recreated | native INSERT | [100, 6] after | [100, 6] after | [100, 6] after | — | — |

Only the eight cells of "created" that were `table … not found` moved. On the local catalog no cell moved.
Where RePark and Spark differ in the rows "dropped", the difference is older than this change and the same on
the local catalog: RePark says `table … not found` where Spark says `TABLE_OR_VIEW_NOT_FOUND`, and Spark's Glue
client passes the SDK's `EntityNotFoundException` through where RePark says `SCHEMA_NOT_FOUND`. With the cache
on, Spark answers from what it read before B's change.

`test_catalog_later_names.py` runs every row on both stand-ins and both doors, and compares A with a fresh
session. On the wheel of `8b7289afb` the row "created" fails on both catalogs and the other rows pass.

### Requests

Of the 54 statements measured on both doors and both services, 50 send what they sent before. The other four
are one statement, `SELECT` of a table in a namespace that does not exist, on two doors and two services: it
sent nothing and now sends one `GetNamespace`. That is the one case where the session's own knowledge says
"no such namespace", and the request is what tells it whether that is still true.

A namespace that another session created costs one more request, once per session: the first statement that
names it sends `GetNamespace`, then what a fresh session sends. `SELECT` sends 2 requests where a fresh session
sends 1; `INSERT` 8 where it sends 7. The next statement sends what a fresh session sends.

### A name that the service refuses

The vendored S3 Tables client gives an unmapped service error as `Unexpected => Operation failed for hitting
aws sdk error: …` with the SDK's debug form: about 900 characters with every header and the raw body. The
catalog guard now replaces that text, for the writes it passes on, with the request, the name, the catalog and
the service's own code and message. The kind and the retryable flag stay, the original goes to a `debug` log
line, and a refusal without the SDK's form keeps its text. No rule of RePark's own about names is added: the
name is refused by the service's answer only.

| Statement, S3 Tables | Before | After |
|---|---|---|
| `CREATE TABLE sc.ns.CaseName`, `` `t-x` ``, `` `my table` ``, `` `tablé` ``, `Three` | the SDK's debug form, 889 characters | ``Cannot create table `ns.CaseName` in the catalog `sc` at table bucket `<ARN>`: BadRequestException: The specified table name is not valid.`` |
| `CREATE TABLE … AS SELECT`, `CREATE OR REPLACE TABLE … AS SELECT`, `writeTo(...).create()`, `saveAsTable` with such a name | the same | the same, with the name |
| ``CREATE NAMESPACE sc.`Bad-Ns` `` | the same, 901 characters | ``Cannot create namespace `Bad-Ns` in the catalog `sc` at table bucket `<ARN>`: BadRequestException: The specified namespace name is not valid.`` |
| ``ALTER TABLE sc.ns.ok RENAME TO ns.`ok-r` `` | the same, 889 characters | ``Cannot rename table `ns.ok` to `ns.ok-r` in the catalog `sc` …: BadRequestException: The specified table name is not valid.`` |
| `ALTER TABLE … SET LOCATION` outside the table bucket (`D-SET-LOCATION`, `location-move-refused`) | `Unexpected => Operation failed for hitting aws sdk error, source: aws sdk error: BadRequestException(…)`, 325 characters | ``Cannot commit to table `ns.t` in the catalog `sc` at table bucket `<ARN>`: BadRequestException: The specified metadata location is not valid.`` |

The same treatment covers `DROP NAMESPACE`, `DROP TABLE` and `register_table`, though none of them gave a dump
on the matrix. On Glue no statement of the matrix gave one, before or after. The last row is also the text of the
race below on S3 Tables.

The AWS acceptance leg `stand-in-assumptions` reads the service's code from this line too, as it read it
from the debug form. Its answers on the stand-in were recorded again: only the six refusal texts of the
`names` cell changed, and their code is `BadRequestException` as before.

### Glue without `warehouse`

Iceberg's Java `GlueCatalog` registers without `warehouse` and needs it only to place a table in a database
without a location. RePark refused to register. Measured on the Glue stand-in:

| Step | Spark 4.1.2, Iceberg 1.11.0 | RePark before | RePark after |
|---|---|---|---|
| register the catalog | registered | ``Glue catalog requires a non-empty `warehouse` property`` | registered |
| read and `INSERT` of a table made by another catalog | [1], then [1, 2] | — | the same |
| `CREATE TABLE` and CTAS in a database with a location | made under its location | — | the same |
| `CREATE TABLE`, CTAS and `writeTo(...).create()` in a database without one | `ValidationException: Cannot derive default warehouse location, warehouse path must not be null or empty` | — | `AnalysisException` with the same text; nothing is made |

The Spark door's location policy is `DatabaseLocationOnly` when `warehouse` is absent or blank, and the native
door refuses with the same text. The vendored Glue builder no longer requires `warehouse`, and its
`create_table` refuses as above (see `vendor/iceberg-rust/PROVENANCE.md`). With `warehouse` set, every
statement of the request table sends what it sent before.

### The write that races a drop and a recreate

Measured again, not changed. The setup is the one of section 8: B drops and creates the table again, and
writes it in the second column, as A's commit arrives at the catalog.

| Writer | Recreated | Recreated and written |
|---|---|---|
| RePark, Glue, `INSERT` | succeeds, and A's row lands in the new table | succeeds; the name points to the old table with A's row; B's table and row are lost |
| RePark, Glue, `UPDATE`, `DELETE`, `MERGE` | refused: `Missing required files to delete`. The new table stays | succeeds, as for `INSERT` |
| RePark, S3 Tables, all four | refused: `The specified metadata location is not valid.` The new table stays | the same |

Before and after this change, the outcome, the rows and the table the name points to are the same in all 16
cells. The S3 Tables refusal is now the one line of the table above.

### The matrix

| Verdict | Glue, before | Glue, after | S3 Tables, before | S3 Tables, after |
|---|---:|---:|---:|---:|
| EQUAL | 862 | 863 | 839 | 840 |
| CATALOG-DIFFERENCE | 59 | 59 | 82 | 82 |
| NOT-APPLICABLE | 53 | 53 | 53 | 53 |
| DIFFERENT: the local matrix's own differences | 7 | 7 | 7 | 7 |
| DIFFERENT: a finding | 1 | 0 | 1 | 0 |
| DIFFERENT that nothing explains | 1 | 1 | 1 | 1 |
| STAND-IN-GAP | 0 | 0 | 0 | 0 |

The one cell that moved on each catalog is `LC-CREATED`, from SVC-OTHER-SESSION-NAMESPACE to EQUAL. The entry
has left `services.json`, and its reproduction in `test_catalog_findings.py` runs on both catalogs without
an `xfail` mark. The cell that nothing explains is `CAT-DEFAULT-CATALOG` on both wheels: when every family
runs in one process, `CREATE TABLE ns.dc_…` finds no namespace `ns`. Run with its family alone, it answers as
the local catalog does. It is older than this change.

The stand-ins recorded 16,922 requests to Glue and 18,605 to S3 Tables before, and 16,925 and 18,608 after.
The three more are all in `LC-CREATED`: the `GetNamespace` of the later namespace and the two loads of the read
that now runs. No other cell sends more or fewer. No cell of either catalog shows the SDK's debug form any more;
before, four cells of S3 Tables did.

On the local catalog no cell moved: `icematrix diff` against the stored matrix `e43f0e80` gives "Moved: 0
cells", with EQUAL 827, DIFFERENT 1, REFUSED-REGISTERED 16 and SPARK-CANNOT 139.

### What only AWS can prove

- That Glue's `GetDatabase` and S3 Tables' `GetNamespace` answer `EntityNotFoundException` and
  `NotFoundException` for an absent namespace, which the check reads as "absent".
- That a database or namespace created by one client is seen at once by `GetDatabase` or `GetNamespace` of
  another.
- The texts of S3 Tables' `BadRequestException` for a refused table name, namespace name and metadata location.
  The stand-in's rule for names is an assumption.
- That Glue registers and reads without `warehouse` with the job's role.
