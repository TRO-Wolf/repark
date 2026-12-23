# A session beside a namespace it cannot list

Written December 22, 2026, before the code, and completed with it. Later the same day
[fewer requests to the catalog service](catalog-requests-2026-12-22.md) made every namespace resolve by
name and the session start list no tables; the sections below say where that changed this document.

## The failure

When a session registers a Glue or S3 Tables catalog, RePark lists the tables of every namespace. If
one listing fails, the registration fails and the session does not start. A role that may list only
its own namespaces cannot use RePark on a shared catalog. The nightly AWS acceptance run has failed on
this since December 20, 2026: another namespace appeared in the table bucket, and its listing answers
`AccessDeniedException`.

The same happens for one throttled or timed-out listing, and in the calls that list again:
`refresh_catalog_provider`, `create_namespace`, and the native door's name refresh after a write.

## What registration does

| Namespace | Before | After | Since the catalog-requests change |
|---|---|---|---|
| Its listing succeeds | its table names are kept as a fixed directory | unchanged | not listed at registration; listed when a statement first needs a list, and that list is kept |
| Its listing fails, for any reason | the session does not start | registered without a directory, and a warning is logged | not listed at registration; a listing that fails warns once and is asked again next time |

A namespace without a directory is called *unlisted* below. Nothing depends on the kind of catalog: the
change is in `ReparkCatalogProvider`, below every door and above every catalog.

## Catalog calls when a session starts

`N` namespaces, one level deep.

| Call | Before | After | After, with one refused listing | Since the catalog-requests change |
|---|---:|---:|---:|---:|
| `list_namespaces` of the catalog | 1 | 1 | 1 | 1 |
| `list_namespaces` below a namespace | N | N | N | N |
| `list_tables` | N | N | N | 0 |
| **1, 50 and 500 namespaces, all calls** | **3, 101, 1001** | **3, 101, 1001** | 3, 101, 1001 | 2, 51, 501 |

Glue and S3 Tables answer the second row without a request, so the service sees `N + 1` requests, and
since the catalog-requests change 1.

**Listing nothing at registration was considered and not chosen.** Spark does that: it loads a catalog
on first use, `SparkCatalog.initialize` lists nothing, and each `SHOW TABLES` asks again. The vendored
provider lists a namespace on its first use. For RePark it would save `N` requests per session. It would
also change an answer: today a table that another process creates after the session started is not found
by `SELECT` until the catalog is refreshed, and with a late listing it would be found if nobody had named
the namespace yet. Two tests pin the present answer. The owner can decide on it
separately.

The owner decided for it on December 22, 2026 (item B4), and the catalog-requests change does it. A table
that another process creates after the session started is now found by name, as Spark finds it (measured,
see [the answers that change](catalog-requests-2026-12-22.md#answers-that-change)). The two tests that
pinned the old calls, `a_session_start_makes_the_same_catalog_calls_as_before` and
`test_a_session_starts_beside_a_namespace_it_cannot_list`, now pin one request at the start. The tests in
`catalog/tests/catalog.rs` that pinned a listing that stays stale still pin it, for a table created after
the namespace was first listed.

## What a statement does in an unlisted namespace

| Statement | Answer |
|---|---|
| Any statement that names a table | loads that table by name, one `load_table`, no listing |
| … and the load fails | if the catalog says that the table does not exist: "not found", as always. Otherwise an error with the table's name and the service's code and message |
| `SHOW TABLES IN`, `SHOW TABLE EXTENDED`, `spark.catalog.listTables` | asks the catalog, as in every namespace. A refusal is an error with the namespace's name and the service's code and message |
| `SHOW NAMESPACES`, `USE`, `DESCRIBE NAMESPACE` | unchanged, they list no table |
| `SHOW TABLES` of the native door and `information_schema` | lists the other namespaces in full. Of this one it shows the tables that the session has resolved by name, and a warning with the reason is logged. Since the catalog-requests change the warning is also a Python `UserWarning`, once per namespace and session |
| `DROP NAMESPACE`, and `CALL remove_orphan_files` in a local warehouse | refused with the listing error, because both must see every table before they delete |
| A write | commits. The name refresh after it tries the listing once and does not fail the statement |

`information_schema` spans every namespace, and its interface cannot report an error for one of them. The
resolved names are in it because the native door answers `SHOW COLUMNS FROM t` and `SHOW CREATE TABLE t`
from it: without them both would return no row for a table that exists.

## What is kept, and for how long

- **A listing that succeeded** is kept as today, until a write in that namespace or a refresh. Since the
  catalog-requests change it is taken when a statement first needs it, and a write forgets it without a
  request.
- **A refusal is not kept.** The next statement that lists the namespace asks again. When it succeeds,
  the namespace has a directory from then on, like the others.
- **A table loaded by name** is loaded again for each statement, as today. Since the catalog-requests
  change a statement loads it once, however many times its planning asks.

`REFRESH TABLE`, a catalog refresh and a write in the namespace list it again as well. If a namespace had
a directory and its new listing fails, it becomes unlisted: names resolve against the catalog instead of
an old list.

## The error text

The two AWS catalogs put the debug form of the whole SDK response into their error: the message three
times, all headers and the raw body. For a failed listing, and for a failed load in an unlisted
namespace, RePark reads the code and the message out of it:

```
Unexpected => Cannot list the tables of namespace `other`: AccessDeniedException: User: … is not
authorized to perform: s3tables:ListTables on resource: … because no identity-based policy allows the
s3tables:ListTables action
```

The kind of the error and its retryable flag stay. An error without such a response keeps its own text
behind the same first words. "Namespace not found" is passed on as it is.

The code and the message are read from text because the catalogs keep nothing else. The alternative was a
typed field in the vendored error. It would touch every error of both catalogs, and a catalog that
RePark did not write would still not fill it. Tests run the real Glue and S3 Tables clients against a
local endpoint, so an SDK that changes its text fails them.

**One reason was still missing; the catalog-requests change added it (item B7).** If the catalog service
answers but storage refuses the metadata file, the error said "Cannot load table `other.t`: Failure in
doing io operation" and not why. The table metadata cache
of the vendored code drops the cause of a failed read (`table_metadata_cache.rs`, `load_or_fetch_table_metadata`).
That is so in every namespace. Repairing it would change the error text of catalogs that list normally, so
it is not part of this change.

## When the list of namespaces is refused

| | Spark | RePark, before and after | Since the catalog-requests change (item B6) |
|---|---|---|---|
| Session start | works, the catalog is not even loaded | fails with the service's error | works when the refusal is `AccessDeniedException`, with a warning that names the catalog, its bucket or account, and the reason; any other failure still stops it |
| `SHOW NAMESPACES` | fails | — | fails with the reason |
| A table by name | works | — | works; a failure names the catalog and the bucket or account |

The Spark column is read from the sources of Spark 4.1.2 (`CatalogManager.catalog`,
`ShowNamespacesCommand`) and Iceberg 1.11.0 (`SparkCatalog.initialize`, `listNamespaces`, `load`). It was not
measured, because a local catalog cannot be made to refuse. The other statements about Spark in this
document come from the same reading.

This stays as it is. It needs another mechanism: RePark would have to accept any namespace name without
knowing that it exists, and it would no longer notice a wrong account, region or table bucket when the
session starts.

The owner ruled otherwise on December 22, 2026 (item B6). The catalog-requests change accepts any namespace
name in that case, and makes the warning at the start and the first error name the bucket or account. How
the two kinds of failure are told apart is in [its design](catalog-requests-2026-12-22.md#b6-when-the-namespace-list-is-refused).

## What changes for a catalog whose namespaces all list

No listing, no name resolution and no error text. Four answers change when a call of such a catalog
fails:

| Case | Before | After |
|---|---|---|
| The name refresh after a committed change fails, native door | the statement reports a failure although its change is committed | it succeeds, as on the Spark door and as in Spark |
| `listTables` when the listing fails | the names from the last refresh, without a word | the error |
| `tableExists` when the check of the namespace fails | that error | the answer of the check of the table |
| The dbt adapter, when the listing of an existing schema fails | an empty schema. dbt then builds an incremental model from the start and replaces its table | an error |

## What a live AWS proof needs

Nothing here was run against AWS. The tests use a scripted catalog and the real Glue and S3 Tables
clients against a local endpoint. One cell in the acceptance module could prove it live. It needs:

- a namespace in the acceptance table bucket for which the role has no `s3tables:ListTables`, with one
  table that the role may read (`s3tables:GetTable`, `s3tables:GetTableData`);
- for Glue, a database for which the role has no `glue:GetTables`, with one table that it may read.

The cell starts a session, reads that table by name, and expects `SHOW TABLES IN` and `listTables` on the
namespace to raise with `AccessDeniedException` while the role's own namespace lists.

## Where each part is

| Part | File |
|---|---|
| Registration, refresh, and the fallback to an unlisted namespace | `crates/repark-iceberg/src/catalog/provider.rs` |
| Resolution by name | `crates/repark-iceberg/src/catalog/unlisted_schema.rs` |
| The error text | `crates/repark-iceberg/src/catalog/service_error.rs` |
| The same error text for statements that load without the provider, such as `DESCRIBE` and the writes | `EncryptionGuardCatalog` in `crates/repark-iceberg/src/catalog/encryption_guard.rs`, the wrapper around every catalog that RePark builds |
| `listTables`, `getTable` and `listColumns` no longer read a refusal as "no tables" or "not found" | `python/repark/src/repark/spark/catalog.py`, `catalog_surface.py` |
| The dbt adapter raises when an existing schema cannot be listed | `python/dbt-repark/src/dbt/adapters/repark/impl.py` |

`unlisted_namespace_schema` and `defer_namespace_listings` existed. The Spark door used them when the name
refresh after a commit failed. They did not fit as they were: the schema they built listed the namespace
on its first use, so a refused listing failed the next `SELECT`. The first one now builds a schema that
resolves by name. The second one is gone, because the refresh itself falls back.
