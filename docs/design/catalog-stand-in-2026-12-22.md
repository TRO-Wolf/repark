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
| the same | versions count up from 0; without a `VersionId` the update is taken | assumed |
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
stand-in, under another host name, and the run records which cell did that.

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
- One writer. The conflict test has two commits, not a race.
