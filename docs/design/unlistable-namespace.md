# A session beside a namespace it cannot list

Written December 22, 2026, before the code.

## The failure

When a session registers a Glue or S3 Tables catalog, RePark lists the tables of every namespace. If
one listing fails, the registration fails and the session does not start. A role that may list only
its own namespaces cannot use RePark on a shared catalog. The nightly AWS acceptance run has failed on
this since December 20, 2026: another namespace appeared in the table bucket, and its listing answers
`AccessDeniedException`.

The same happens for one throttled or timed-out listing, and in every call that builds the provider
again: `refresh_catalog_provider`, `spark.catalog.refreshTable`, and the name refresh after a write.

## What registration does

| Namespace | Before | After |
|---|---|---|
| Its listing succeeds | its table names are kept as a fixed directory | unchanged |
| Its listing fails, for any reason | the session does not start | registered without a directory, and a warning is logged |

A namespace without a directory is called *unlisted* below. Nothing depends on the kind of catalog: the
change is in `ReparkCatalogProvider`, below every door and above every catalog.

## Catalog calls when a session starts

`N` namespaces, one level deep.

| Call | Before | After | After, with one refused listing |
|---|---:|---:|---:|
| `list_namespaces` of the catalog | 1 | 1 | 1 |
| `list_namespaces` below a namespace | N | N | N |
| `list_tables` | N | N | N |
| **1, 50 and 500 namespaces, all calls** | **3, 101, 1001** | **3, 101, 1001** | 3, 101, 1001 |

Glue and S3 Tables answer the second row without a request, so the service sees `N + 1` requests.

**Listing nothing at registration was considered and not chosen.** Spark does that: it loads a catalog
on first use, `SparkCatalog.initialize` lists nothing, and each `SHOW TABLES` asks again. The vendored
provider lists a namespace on its first use. For RePark it would save `N` requests per session. It would
also change an answer: today a table that another process creates after the session started is not found
by `SELECT` until `REFRESH TABLE` or a refresh of the catalog, and with a late listing it would be found
if nobody had named the namespace yet. Two tests pin the present answer. The owner can decide on it
separately.

## What a statement does in an unlisted namespace

| Statement | Answer |
|---|---|
| Any statement that names a table | loads that table by name, one `load_table`, no listing |
| … and the load fails | if the catalog says that the table does not exist: "not found", as always. Otherwise an error with the table's name and the service's code and message |
| `SHOW TABLES IN`, `SHOW TABLE EXTENDED`, `spark.catalog.listTables` | asks the catalog, as in every namespace. A refusal is an error with the namespace's name and the service's code and message |
| `SHOW NAMESPACES`, `USE`, `DESCRIBE NAMESPACE` | unchanged, they list no table |
| `SHOW TABLES` of the native door and `information_schema` | lists the other namespaces. The rows of this one are missing, and a warning with the reason is logged |
| `DROP NAMESPACE`, `CALL remove_orphan_files` | refused with the listing error, because both must see every table before they delete |
| A write | commits. The name refresh after it tries the listing once and does not fail the statement |

`information_schema` spans every namespace and its interface has no way to report an error for one of
them. It shows what the role may see, as the SQL standard has it.

## What is kept, and for how long

- **A listing that succeeded** is kept as today, until a write in that namespace or a refresh.
- **A refusal is not kept.** The next statement that lists the namespace asks again. When it succeeds,
  the namespace has a directory from then on, like the others.
- **A table loaded by name** is loaded again for each statement, as today.

`REFRESH TABLE`, a catalog refresh and a write in the namespace list it again as well. If a namespace had
a directory and its new listing fails, it becomes unlisted: names resolve against the catalog instead of
an old list.

## The error text

The two AWS catalogs put the debug form of the whole SDK response into their error: the code and the
message three times, all headers and the raw body. For a failed listing, and for a failed load in an
unlisted namespace, RePark reads the code and the message out of it:

```
Unexpected => Cannot list the tables of namespace `other`: AccessDeniedException: User: … is not
authorized to perform: s3tables:ListTables on resource: … because no identity-based policy allows the
s3tables:ListTables action
```

The kind of the error and its retryable flag stay. An error without such a response keeps its own text
behind the same first words. "Namespace not found" is passed on as it is.

The code and the message are read from text because the catalogs keep nothing else. The alternative was a
typed field in the vendored error. It would touch every error of both catalogs, and a catalog that
RePark did not write would still not fill it. Two tests run the real Glue and S3 Tables clients against a
local endpoint, so an SDK that changes its text fails them.

## Where each part is

| Part | File |
|---|---|
| Registration, refresh, and the fallback to an unlisted namespace | `crates/repark-iceberg/src/catalog/provider.rs` |
| Resolution by name | `crates/repark-iceberg/src/catalog/unlisted_schema.rs` |
| The error text | `crates/repark-iceberg/src/catalog/service_error.rs` |
| The same error text for statements that load without the provider, such as `DESCRIBE` and the writes | `crates/repark-iceberg/src/catalog/session_tables/mod.rs` |

`unlisted_namespace_schema` and `defer_namespace_listings` existed. The Spark door used them when the name
refresh after a commit failed. They did not fit as they were: the schema they built listed the namespace
on its first use, so a refused listing failed the next `SELECT`. The first one now builds a schema that
resolves by name. The second one is gone, because the refresh itself falls back.
