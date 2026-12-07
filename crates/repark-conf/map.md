# repark-conf: settings declared once, read from a snapshot

**Ring 0 (foundation) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit F1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

A setting is declared in one place, with its key, type, default and history. A session holds the values a user
set. A query takes an immutable snapshot when it starts and reads nothing else until it ends.

## What it owns

- **The declarations.** One entry per setting the engine reads: the key (for example `spark.sql.ansi.enabled`),
  the value type, the default, how a value is validated, and the release in which RePark's default or meaning
  changed, if it did.
- **Typed access.** Code reads a setting through its declared entry and gets a typed value. There is no read by
  string at a use site.
- **The session's settings.** What `SET` and `RESET` change, validated against the declarations. A key the
  engine does not declare is stored and returned as Spark does, and is never interpreted.
- **The snapshot.** An immutable, cheaply cloned, serializable copy of every declared setting's value at the
  moment a query starts.

## What must always hold

1. **Declared once.** No setting key appears as a string literal outside its declaration in engine code.
2. **One snapshot per query.** Parsing options, analysis, planning and execution of one query all read the same
   snapshot. Nothing reads the session's live values after the snapshot is taken.
3. **No ambient state.** No global, no thread-local, no read of the process environment (rule 7). A snapshot is
   passed to whoever needs it.
4. **Spark's default unless stated.** A default equals Spark 4.1.2's, measured. A setting whose default RePark
   changes says so in its declaration, with the reason and the release.
5. **A snapshot is data.** It serializes and loads back equal, so a worker on another machine runs a fragment
   under the settings the coordinator planned it with.
6. **An invalid value is refused when it is set,** with Spark's error condition for it, not when it is read.

## What it may depend on

`repark-error`. No outside crate today; an outside dependency is asked of the owner by name in the unit that
needs it.

## What it must not contain

- The parsing of `SET` statements (that is the parser's), the session, the catalog, or variables.
- A setting that switches an answer for one caller only. A setting changes behaviour for the whole query that
  holds the snapshot.
- Cargo features that change an answer (rule 11).

## Exit tests

- **F1:** every Spark setting RePark reads today is declared, shown by an inventory of today's code against the
  table. Defaults equal Spark 4.1.2's for the declared set, measured. A snapshot taken before a `SET` does not
  see it. Serialization round trip. An invalid value is refused at `SET` with Spark's condition.

## Ideas this follows

ClickHouse's settings history; Spark capturing the mode into the expression at analysis. The warning comes from
Polars and Spark: settings read from anywhere, at any time, make a query's meaning depend on when it ran.
