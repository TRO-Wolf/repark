# repark-connector-api: what a catalog and a table offer the engine

**Ring 1 (contracts) of RePark's own engine.** Status: the describing half, engine unit F5b, on F0's skeleton
(the second half of the build plan's unit F5, after the logical plan it depends on).
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

The seam between the engine and where data lives. A catalog says which tables exist and describes one; later
halves say how a table is scanned and written. The engine knows a table only through what this crate lets a
connector say about it.

The crate grows in halves. The describing half is built in unit F5b: it is what the analyzer needs. Scans with
pushdown, splits, statistics, reported partitioning, writers that return commit messages, and row-level changes
come with planning and execution in stages S3 to S5 and are not part of this contract yet.

## What it owns

- **Identifiers.** A catalog name and a multi-part table name, with the dialect-independent facts about them
  (how many parts, which part is the namespace).
- **The table description.** The schema with field ids; partitioning and sort order as declared by the table;
  properties; the version it was read at; and the table's capabilities: which row-level changes it supports and
  in which mode, time travel, branches and tags.
- **The view description.** A view's definition and the settings it was created under.
- **The loading trait.** How a catalog is asked for a description. This does input and output.
- **The analyzer's lookup.** A trait over descriptions already loaded: name parts in, description out. It does
  no input or output.

## What must always hold

1. **The analyzer never waits on a catalog.** The names a statement refers to are collected from its plan spec,
   their descriptions are loaded through the loading trait, and analysis then runs against the loaded set. The
   analyzer's lookup cannot do input or output.
2. **A description is a snapshot.** It is immutable for the query and carries the version it was read at. The
   version that was analyzed is the version that is planned and executed.
3. **Field ids travel.** A schema handed to the engine keeps the ids the table assigned.
4. **Capabilities are declared.** The engine asks what a table supports and is told; it does not find out by
   trying an operation and catching the failure.
5. **Plain data across the seam.** No type of a storage library, of Iceberg, or of DataFusion appears in this
   crate's interface (rule 6). A connector translates on its own side.
6. **Small traits** (rule 4): no trait has more than ten methods. A catalog, a table, and later a scan and a
   writer are separate roles with separate traits.
7. **One committer.** When writing arrives, writers return commit messages and a single committer applies them.
   Nothing in this crate lets two places commit.

## What it may depend on

`repark-plan-logical` (a declared same-ring edge: a view may hold a bound plan, and the later halves pass bound
filter expressions to a source), `repark-types` and `repark-error`. No outside crate today. The loading trait
is asynchronous; if that needs a helper crate, it is asked of the owner by name in unit F5b.

## What it must not contain

- A connector. Iceberg, files and the in-memory tables each get a crate in ring 6.
- The session's catalog state: the current namespace, temporary views, variables. That is ring 7.
- `repark-plan-spec` (rule 1).

## Exit tests

- **F5b:** every trait is under the method limit. An in-memory catalog passes the test kit's suite for the
  describing half: a table found by one, two and three name parts; a table that does not exist; a description
  that stays what it was after the table changes; field ids kept; capabilities reported.

## Ideas this follows

Spark's DataSource V2 and its row-level operations; Trino's connector interface, which is large and yet has four
small dependencies; DuckDB's table functions; Flink's abilities.

## Notes for the next unit

Not contract text. Unit F5b, 2026-12-07. Step 0 measured Spark 4.1.2 with Iceberg 1.11.0 and the session catalog;
the cells are `crates/repark-testkit/tests/fixtures/catalog_lookup.tsv`. No helper crate: the loading trait returns
the standard library's boxed `Future`.

**Decisions** (step 0 item 3).
- **Two roles, two traits.** `Catalog` (a connector's, 2 methods: `names`, `load`) answers a `Request` with a
  boxed future. `RelationLookup` (the analyzer's, 4 methods: `temporaries` and `answer` required, `resolve` and
  `namespace` provided) is synchronous and reads answers already loaded, so the analyzer cannot wait (invariant 1).
- **Names first, in rounds.** A statement's names are `Reference`s (parts as written, time travel).
  `Descriptions::requests` applies Spark's split (temporary first; a first part that is a registered catalog,
  `spark_catalog` in any case; else the current catalog, and the current namespace for one part) and returns only
  new requests; the caller awaits them (`Descriptions::load`, or concurrently) and adds the answers. A view body is
  a next round under `Context::inside(view)`: its creation catalog, namespace, captured `spark.sql.caseSensitive`,
  and only the temporary names it referred to.
- **No session state here.** `Context` (current catalog and namespace, registered catalogs, the case setting,
  which temporaries are visible) and the temporaries are plain data the session (ring 7) hands in per statement.
- **The version read** is `Version { selector, snapshot }`, chosen by the catalog once. One answer per request, the
  first kept (`Descriptions::add`), so every reference to one name and time travel in a statement sees one version
  (Spark's `relationCache`). `table_ref` copies selector and snapshot into the plan's `TableRef`.
- **To the plan.** `table_ref` and `scan(ids, reads)`: columns by ordinal (`Read::Field`, `Read::Metadata`,
  `Read::RowId`), type, nullability and field id from the description; labels are display only. A session relation
  (temporary view, DataFrame view, in-memory table, cached frame) is `CatalogRef::Session`; a catalog table,
  `spark_catalog` included, is `CatalogRef::Named`.
- **A SQL temporary view** is a `ViewDescription` (text, creation catalog and namespace, captured settings, the
  temporary names it read). The front binds the text again at each reference, as Spark does (measured).
- **Identity.** `identity` (Iceberg's table UUID) and `name` are what two versions share (`same_table`); equality
  is exact over every field. Errors: the lookup raises Spark's conditions; a broken description or a wrong kind of
  answer is `INTERNAL_ERROR` (a connector defect), kept as that request's answer.
- **Capabilities** are a closed enum, at most one mode per row change, every match exhaustive: a new capability
  fails to compile until each match decides. Iceberg's Spark capabilities are the same for v2, v3 and both modes
  (measured); the modes come from `write.{delete,update,merge}.mode`, so a connector declares them here.

| Public item | What it is |
|---|---|
| `Identifier`, `RelationName`, `quoted` | namespace and name; a name with its `CatalogRef`; Spark's `toSQLId` |
| `TableDescription`, `ViewDescription`, `ViewKind`, `Relation` | the descriptions; `check`, `same_table`, `supports`, `table_ref`, `scan`, `scan_all`, `row_id_type` |
| `Version`, `TimeTravel` | the version read (selector, snapshot; `answers`); what a reference asked for (Spark's two forms) |
| `PartitionField`, `SortField`, `Transform`, `RowIdentifier` | as declared, a source by its ordinal path; the row identifier names metadata columns |
| `Capability`, `RowMode`, `RowChange`, `Capabilities` | the closed set |
| `Catalog`, `Request`, `Answer`, `Pending` | loading |
| `RelationLookup`, `Context`, `Temporaries`, `Reference`, `Descriptions` | the lookup and the loaded set |
| `relation_request`, `namespace_request`, `find_temporary` | Spark's split, shared by planning and lookup |
| `table_or_view_not_found`, `schema_not_found`, `time_travel_unsupported` | the refusals in Spark's terms |
| `Read`, `ROW_ID_LABEL` | what a scan reads |

Stored forms (`repark_error::text`): `(table :name (name (named "ice") (identifier ["ns"] "t")) :identity ..
:schema [..] :metadata [..] :row_id (row_id [0 1])|- :partitioning [(partition [1] (bucket 4) "id_bucket")]
:sort_order [(sort [0] identity desc nulls_last)] :properties [(entry "k" "v")] :version (read SELECTOR SNAPSHOT|-)
:capabilities [read (delete copy_on_write) ..])` and `(view :name .. :kind temporary :text ".." :catalog ..
:namespace [..] :settings [..] :columns [..] :query_columns [..] :temporaries [[..]] :properties [..])`; the
reader goes through `check` and `Capabilities::new`.

**What a connector writes.** `TableDescription::new(RelationName::named(catalog, namespace, name), identity,
schema with field ids)`, then `metadata` (Iceberg's reserved ids: `_file` 2147483646, `_pos` 2147483645,
`_spec_id` 2147483643, `_partition` 2147483642, `_deleted` 2147483644; v3 `_row_id` 2147483540,
`_last_updated_sequence_number` 2147483539), `row_id` (`_file`, `_pos`) when it declares a row change,
`partitioning`, `sort_order`, `properties`, `version` and `capabilities`. Answer `Missing` for a missing
namespace or table (the lookup renders `TABLE_OR_VIEW_NOT_FOUND` or `SCHEMA_NOT_FOUND` by the request's kind);
refuse with the catalog's own condition (`REQUIRES_SINGLE_PART_NAMESPACE` from a session-style catalog,
`REPARK_TABLE_VERSION_NOT_FOUND` for a missing snapshot, branch, tag or timestamp, where Iceberg raises an
unconverted exception); for time travel on a table that cannot travel, answer its current description and the
lookup refuses from the declared capability (`UNSUPPORTED_FEATURE.TIME_TRAVEL`). Name parts `branch_x`, `tag_x`,
`snapshot_id_n` are the connector's to read, as Iceberg's catalog does.

**Left for the scan and write halves.** Pushdown, splits, statistics, reported partitioning; read options
(Iceberg's `branch`; Spark's `versionAsOf`/`timestampAsOf`, both at once is `INVALID_TIME_TRAVEL_SPEC`; Iceberg
1.11 refuses `tag`, `snapshot-id`, `as-of-timestamp`); a metadata column's preserve-on-delete, update and reinsert
flags; the metadata each row-change mode requires; writers, commit messages, one committer; DDL, listing, views
in an Iceberg catalog (hadoop has none); streaming capabilities. Measured, not yet followed: a held DataFrame or
a DataFrame view over an Iceberg table reads the snapshot current when its query runs.

**Files.** `name.rs`, `describe.rs`, `capability.rs`, `check.rs`, `load.rs`, `lookup.rs`, `loaded.rs`, `scan.rs`,
`stored.rs`, each with `x/tests.rs`; `tests/generated/` (2,500 generated relations: scans, stored forms, damage).
