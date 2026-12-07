# repark-connector-api: what a catalog and a table offer the engine

**Ring 1 (contracts) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit F5b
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
