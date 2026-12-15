# repark-conf: settings declared once, read from a snapshot

**Ring 0 (foundation) of RePark's own engine.** Status: first code, engine unit F1, on F0's skeleton.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Files

| Path | Holds |
|---|---|
| `src/lib.rs` | The modules and the public names. |
| `src/declaration.rs` | `Declared` and `Setting`; the kinds `Flag`, `Int`, `Choice`, `Zone`, `Text`, `Prefix`; Spark's parsing and refusals. |
| `src/keys.rs` | The declarations: every key RePark reads, and `DECLARED`, `PREFIXES`, `declaration`. |
| `src/choices.rs` | The options of the three choice settings, in Spark's order. |
| `src/zone.rs`, `src/zone_ids.txt` | Spark's time-zone check; the 603 region IDs of the measured JVM (Zulu 17.0.15); `region_ids` lists the check's region ids for a caller that supplies zone rules (the shadow). |
| `src/session.rs` | `Settings`: `from_builder`, `set`, `unset`, `get`, `snapshot`. |
| `src/snapshot.rs` | `Snapshot`: typed reads, prefixes, the text form and its reader. |
| `tests/settings.rs`, `tests/fixtures/settings.txt` | The measured settings: 63 settings over 62 keys, an unknown key, a key in other letter case, 40 time zones. |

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
the Spark dialect reads. Unit A2's second fix added `STABLE_DERIVED_COLUMN_ALIAS` (a Flag, default false) and `COLLATION_TRIM_ENABLED` (an undeclared Text: Spark 4.1.2's conf.get answers SQL_CONF_NOT_FOUND for it, yet the parser reads it); the dialect refuses the first at true and the second at any value but true. Stated differences: the session time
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
