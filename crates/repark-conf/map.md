# repark-conf: settings declared once, read from a snapshot

**Ring 0 (foundation) of RePark's own engine.** Status: first code, engine unit F1, on F0's skeleton.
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

## Files

| Path | Holds |
|---|---|
| `src/lib.rs` | The modules and the public names. |
| `src/declaration.rs` | `Declared` and `Setting`; the kinds `Flag`, `Int`, `Choice`, `Zone`, `Text`, `Prefix`; Spark's parsing and refusals. |
| `src/keys.rs` | The declarations: every key RePark reads, and `DECLARED`, `PREFIXES`, `declaration`. |
| `src/choices.rs` | The options of the three choice settings, in Spark's order. |
| `src/zone.rs`, `src/zone_ids.txt` | Spark's time-zone check; the 603 region IDs of the measured JVM (Zulu 17.0.15). |
| `src/session.rs` | `Settings`: `from_builder`, `set`, `unset`, `get`, `snapshot`. |
| `src/snapshot.rs` | `Snapshot`: typed reads, prefixes, the text form and its reader. |
| `tests/settings.rs`, `tests/fixtures/settings.txt` | The measured settings: 56 keys, an unknown key, a key in other letter case, 40 time zones. |

## Notes for the next unit

Not contract text. Measured on Spark 4.1.2 on 2026-12-07; the fixture holds the provenance.

**What the operations mean.** `set` is `spark.conf.set`: the value is stored as given; a key Spark declares
is checked as Spark checks it (a boolean or int is trimmed of characters up to a space, a choice is also
upper-cased, an int's requirement reports the number read); a static key is refused with
`CANNOT_MODIFY_STATIC_CONFIG`; a key RePark does not declare is stored and never read. `get` is
`spark.conf.get`: the stored text, else the declared default, else `SQL_CONF_NOT_FOUND`. `unset` is
`spark.conf.unset`: it removes the stored text. Keys are case-sensitive. `from_builder` takes the values a
session starts with: it checks types and accepts static keys.

**The snapshot.** It copies every stored value and adds the default of every declared key not stored, so a
worker reads the coordinator's values and not its own build's defaults. A typed read parses the copied text;
a text that cannot parse cannot reach it (`set`, `from_builder` and the reader all check), and the read then
falls back to the declared default. The text form is `repark-conf 1`, then one `key<TAB>value` line per key
in key order, escaped by `repark_error::text::escape`. The reader checks each declared key's value.

**The inventory (2026-12-07).** 41 keys and 2 prefixes (`spark.sql.catalog.`,
`spark.sql.iceberg.snapshot-property.`) read by `crates/` and `python/repark/src/`. Unit P1 added
`spark.sql.ansi.enforceReservedKeywords` and `spark.sql.legacy.consecutiveStringLiterals.enabled` (both
`false`, measured), which the Spark parser's options read. Spark-declared keys
carry Spark's type and default; the 13 keys Spark does not declare (Iceberg's write and branch keys, the
Hadoop S3A keys, `spark.repark.memory.limit.gb`, `spark.sql.defaultNamespace`, `spark.app.name`,
`spark.master`) are `Text` with no default, as `SQLConf` treats them. Unit A2's fix round added the 14
flags that change a type, a cast, a refusal or a nullability at analysis (`spark.sql.decimalOperations.allowPrecisionLoss`,
`spark.sql.timeType.enabled`, `spark.sql.preserveCharVarcharTypeInfo` and kin, each default measured), which
the Spark dialect reads. Stated differences: the session time
zone (`UTC`, Spark the JVM's zone), `spark.sql.pyspark.inferNestedDictAsStruct.enabled` (`true`, Spark
`false`) and `spark.sql.warehouse.dir` (none, Spark a path under the working directory). The facade's own
starting values (`spark.app.name` `repark`, PySpark `pyspark-shell`) are the door's, set through
`from_builder`.

**Not done, no cell measured.** `RESET` restoring a builder value; `spark.conf.get(key, default)` checking
the default it is given; refusing a bad value of a key Spark declares but RePark does not read; Java's
non-ASCII digits in an int and its full case folding in a boolean; `unset` of a static key. Region IDs follow
the measured JVM's time-zone data; a later JVM or zone database may differ.

**Public items and who needs them.** The kinds, `Declared`, `Setting`, `Options`, `Spark`, `Difference`,
`Minimum`, `Settings`, `Snapshot`: this contract. `keys::*` and the three choice
enums: the parser's options (P1), the analyzer (A1 onward) and the doors that set values.
