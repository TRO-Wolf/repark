# repark-types: Spark's types, schemas and scalar values, and how they map to Arrow

**Ring 0 (foundation) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit F2.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Layout (unit F2)

| Path | What it holds |
|---|---|
| `src/lib.rs` | The module list and the public re-exports. |
| `src/logical.rs`, `src/logical/tree.rs` | `DataType` and its checked parameters; its `Clone`, `Drop`, `Debug` and `nesting`, all without recursion. NS1 adds `TimestampNs`/`TimestampTzNs` (`TIMESTAMP_NS`/`TIMESTAMPTZ_NS`), named by `is_nanos`/`holds_nanos`. |
| `src/collate.rs`, `src/collate/` | `Collation`: the 145 base names of `collations()`, Spark's name reading (linear), the canonical name, decided equality; `suggest.rs` Spark's proposals. |
| `src/columns.rs`, `src/columns/tree.rs` | `Field` with its optional Iceberg `FieldId`, `Schema`, `Metadata`; metadata values without recursion. `Field::with_metadata` is fallible: a `comment` that is not a string or `null` is refused with `REPARK_SCALAR_TYPE_MISMATCH` (Spark throws a JVM `ClassCastException` from `StructField.sql`); `with_metadata_of(&field)` copies a checked field's metadata. |
| `src/print.rs` | The printers `type_name`, `simple_string`, `catalog_string`, `sql`, by an explicit stack. NS1: `timestamp_ns`/`timestamptz_ns` (simple/catalog), `TIMESTAMP_NS`/`TIMESTAMPTZ_NS` (SQL). |
| `src/zone.rs` | Zone rules as an interface (unit P2b): `ZoneRules`, `RegionRules`, `LocalOffsets`, `Zone`, `Resolved`, `ZoneName`, `SHORT_ZONE_IDS`. |
| `src/compare.rs`, `src/compare/`, `src/fold.rs` | The named comparisons of types; `metadata.rs` Spark's `Metadata.equals`; Java's and `UTF8_LCASE`'s case rules. |
| `src/literal.rs`, `src/literal/` | `Scalar` and its checked values, `Scalar::minimum_decimal` the decimal of an integral literal's digits; `text.rs` literal text, `jdk_float.rs` Java's float text, `same.rs` and `same/` the four comparisons ([src/literal/map.md](src/literal/map.md)), `tree.rs` `Literal.sql`, `Clone`, `Drop`. |
| `src/failure.rs`, `src/keys.rs` | The `repark_error::Error` builders and `MAX_NESTING`; the field metadata keys. |
| `src/stored.rs`, `src/stored/` | The stored forms (unit T1): `kind.rs` types and fields, `meta.rs` metadata, `value.rs` scalars; `tests/` the generator and the hostile texts. NS1 atoms `timestamp_nanos`/`timestamp_tz_nanos`, apart from the plan extension words. |
| `tests/cells/`, `tests/fixtures/` | Tests driven by Spark 4.1.2 cells. Unit tests sit beside each module. |
| `tests/cells/third_review.rs` | The third review's finding tests: maps keyed by a nested float, a top-level float key stored normalized, a map keyed by a map or a `VARIANT` refused, a nested map's value nullability checked against its slot, a `comment` that is not a string refused when the field is built. |
| `tests/fixtures/map_keys.requests.txt`, `map_keys.answers.txt` | 348 Spark 4.1.2 cells (recorder): 244 grouping cells (two maps holding a float in their key or value, at 15 positions, `DOUBLE` and `FLOAT`, eight value pairs each; two-entry maps in other orders) and 104 build cells (`map(k1, 1, k2, 2)` and `map(k1, 1)` with top-level, array, struct and array-of-struct float keys, under `mapKeyDedupPolicy` `EXCEPTION` and `LAST_WIN`). |
| `tests/fixtures/map_key_types.requests.txt`, `map_key_types.answers.txt` | 46 Spark cells: which map key types Spark refuses (`DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE`, 15 cells), the allowed key types (every atomic type, arrays and structs of them, collated strings, CHAR/VARCHAR, TIME, intervals), `NULL_MAP_KEY`, and the empty and `NULL` maps of a refused key type, which exist. |
| `tests/fixtures/short_zone_ids.tsv` | The JVM's 28 `ZoneId.SHORT_IDS` with their targets and what Spark's `getZoneId` resolves each to (Java 17.0.15). |

## Notes for the next unit

**The cells.** One cell per line, tab separated, a header row first; every row carries `id`, `spark`
(4.1.2), `settings` and `recorded_utc`; `\t`, `\n`, `\\` escaped, `\N` null, read by `tests/cells/support.rs`.
A type is generator JSON (`{"a": t, "n"}` array, `{"k", "v", "n"}` map, `{"s": [...]}` struct). F2's files:
`printed.tsv`, `scalars.tsv`, `value_text.tsv`, `equality.tsv`. The fix round of 2026-12-07 added `java_fold.tsv`, `lcase_keys.tsv`,
`case_pairs.tsv`, `collated.tsv`, `named_struct.tsv`, `string_equality.tsv`, `interval_parts.tsv`, `map_keys.*`, `map_key_types.*`, `short_zone_ids.tsv`; code points are decimal
(the spell checker reads hex as words). Re-recording is F6's. Round 2's cells are listed in
[src/literal/map.md](src/literal/map.md).

**Errors** are `repark_error::Error` (invariant 9). RePark's own: `REPARK_TYPE_INTEGER_OUT_OF_RANGE` (Spark raises a raw
`NumberFormatException`), `REPARK_TYPE_NESTING_TOO_DEEP` (Spark: a `StackOverflowError` from the type readers;
`FAILED_TO_PARSE_TOO_COMPLEX` from a SQL statement), `REPARK_SCALAR_OUT_OF_RANGE`, `REPARK_SCALAR_TYPE_MISMATCH`,
`REPARK_COLLATION_EQUALITY_UNDECIDED`, `REPARK_SCALAR_TEXT_TOO_LONG` (a padded `CHAR` text past `MAX_TEXT_BYTES`; Spark 4.1.2 fails with a JVM `OutOfMemoryError` there). Spark's map and grouping refusals are listed in
[src/literal/map.md](src/literal/map.md). `missing_errors_doc` and `missing_panics_doc` are allowed in `lib.rs`.

**Nesting bound.** `MAX_NESTING` is 256 array, map and struct levels (owner ruling, unit DT1): real schemas nest a few dozen
levels. Spark 4.1.2 has no bound of its own: it reads until the JVM stack overflows, and the edge moves with JIT
warm-up (measured 2026-12-08: every shape read at 257; at 1,000 cold JVMs fail with `StackOverflowError` or
`FAILED_TO_PARSE_TOO_COMPLEX` and warm ones read arrays). The engine refuses a type past 256 where Spark reads it: a
known difference, pinned in `repark-parser-spark/tests/types/nesting.rs::a_type_spark_reads_past_256_levels_is_refused_divergence`.
The value constructors, the stored-form reader, function signatures and the parser's type grammar refuse past it
(`REPARK_TYPE_NESTING_TOO_DEEP`); a text deep enough to pass the parser's `DEPTH_LIMIT` first still gets
`FAILED_TO_PARSE_TOO_COMPLEX`. A type built in code (a catalog schema) is not checked against the bound; every
operation still uses an explicit stack, so a deeper type built in code is still safe. Type parts are shared (`Arc`):
`clone` is shallow and a value chain stops at 256 levels.

**Taking a type or a value apart.** `DataType`, `Scalar` and `MetadataValue` implement `Drop`, so Rust refuses to
move a field out of one by pattern. A caller matches on a reference and clones the child it keeps. The plan spec's
reader was changed this way when the fix round joined it.

**Comparisons.** `PartialEq` is `equals_exact` for a type, `is_identical` for a value; the four comparisons of values
are in [src/literal/map.md](src/literal/map.md). `equals_ignore_field_ids` compares metadata as Spark's `Metadata.equals`
(`compare/metadata.rs`: a long and a double as doubles, `NaN` unequal, `0.0` equal to `-0.0`; inside arrays
`java.util.Arrays.equals`; one object equal to itself). Case-insensitive names follow Java's `String.equalsIgnoreCase`:
equal UTF-16 length, then per code point `toLowerCase(toUpperCase(c))`, from the standard library with a measured
table of the code points Java 17 does not case (Unicode 14 to 17) and `İ` → `i`. Strings are decided when
binary-identical under any collation (after trimming spaces for `RTRIM`), under `UTF8_BINARY`, and under `UTF8_LCASE` by
Spark's lowercase key (`İ` → `i̇`, `ς` → `σ`, else the simple lowercase), measured on every code point.

**The reader left in unit P2b.** `parse_data_type`, `parse_table_schema`, `parse_ddl`, their `ParseOptions` and
`DefaultTimestamp`, `src/read.rs` and `src/read/` (with `fold::spark_upper`, `failure::syntax` and
`failure::quoted_type`, which only it used) are gone; the one grammar for type texts is `repark-parser-spark`'s
(`parse_data_type`, `parse_table_schema`, `parse_ddl`). The read-back cells, the reader grid, the identifier letters,
the letter table and the reader's findings moved to that crate's `tests/types/`; its notes list each cell that does
not agree. The tests that stay here build a fixture type from its `DataType::sql()` form by inverting the printer
(`tests/cells/support.rs::atom`: the leaf whose printed form it is, nested forms split at their top-level commas); no
reader of user-written type text is left in this crate.

**Zone rules as an interface (unit P2b).** No time zone data, no clock. A session hands in `&dyn ZoneRules`; `region(id)`
gives a `RegionRules` (`offset_at`, `local_offsets`: Java's `getOffset(Instant)` and valid offsets with the
transition, in whole seconds) or `None`, Spark's unknown zone. `Zone::resolve` is Spark's rule: a gap moves forward by
its length, an overlap takes the earlier offset unless the preferred one is valid; `instant` is `None` past the `i64`
microsecond range. `ZoneName::read` is `getZoneId` without the availability check. A session's rules agree with Spark
when they carry the JVM's tzdb and region ids and answer as Java does for every second; see the parser crate's notes.

**Literal text.** `Scalar::sql` is `Literal.sql` under a UTC session zone; `Scalar::sql_in(zone)` prints a `TIMESTAMP`
in the session zone's wall time as Spark does (an overlap prints one text for two instants, and Spark reads it back as
the earlier). A collated string prints `'x' collate NAME`; `NAMED_STRUCT` prints field names raw. Float text follows JDK 17. `VARIANT`, `GEOMETRY` and
`GEOGRAPHY` have only a typed `NULL`. An interval from parts refuses a part outside its fields, as Spark does.
A `CHAR(n)` value keeps its text without the padding: `text()` pads on demand and refuses with `REPARK_SCALAR_TEXT_TOO_LONG` a padded text past `MAX_TEXT_BYTES`, before it allocates, `sql` prints `CAST('a' AS CHAR(n))`.

**Depth-safe leaves (unit T3b).** `stored.rs` gives `DataType`, `Scalar`, `Metadata`, `MetadataValue`, `Field`,
`Schema` and `Collation` `repark_error::deep_leaf!` impls. They are safe at any depth by their own explicit
stacks, so the impl calls their own `Clone`, comparison and `Debug`. This is what lets a plan node hold them
([repark-error's stack notes](../repark-error/src/stack/map.md)).

**The stored form (unit T1).** The plan spec's text for types and values, moved here unchanged and built on
`repark_error::text` (its map has the public items and an example). Public items added: `Text` for `DataType`,
`Field`, `Schema`, `Metadata`, `MetadataValue`, `Collation` and `Scalar`; nothing else. A `Scalar` declares a lower bound of its stored text before it writes (8 bytes for each level of each nested value's type: an empty struct prints in 8), so a value chain of 16,000 levels is refused in 17 ms at a 7 MB peak; a `CHAR` declares its padded length.

| Kind | Form |
|---|---|
| Type | `int`, `(decimal P S)`, `(string "COLLATION")`, `(char N)`, `(day_time hour second)`, `(array T NULLABLE)`, `(map K V NULLABLE)`, `(struct FIELD ...)`, `(geometry SRID or -)` |
| Field | `(field "name" T NULLABLE [:metadata [(entry "k" V) ...]] [:id N])` |
| Schema | `[FIELD ...]`, new in T1: nothing printed one before |
| Metadata value | `null`, `true`, `(long N)`, `(double D)`, `"s"`, `(metadata [...])`, `(array [...])` |
| Value | `(int 1)`, `"s"` or `(string "s" "COLLATION")`, `(char N "padded")`, `(binary "hex")`, `(null T)`, `(array T [V ...])`, `(map T [(entry K V) ...])`, `(struct T [V ...])` |

- Writing, reading and dropping use explicit stacks, as every other operation here. The reader refuses a type,
  a value or metadata nested past `MAX_NESTING` (a `REPARK_TYPE_NESTING_TOO_DEEP` cause under the reader's
  error), so a type at the bound reads back on a 2 MiB stack.
- The reader reads only what the writer writes: a sign or leading zero, an overflowing float, a `NaN` tag that is
  no `NaN`, upper-case hex, a `CHAR` text not of its length, a metadata key twice, empty `:metadata`, a
  collation not spelled canonically and a tagged `UTF8_BINARY` string are refused. Metadata keys read in any order
  (the recorder's) and print sorted. A `CHAR` is written padded.
- The round trip compares `equals_exact` for types and `is_identical` for values (signalling `NaN`s generated).

**Arrow.** No conversion lives here (invariant 3: unit F2b). `keys.rs` names the field metadata keys only.

| Key | Fact |
|---|---|
| `PARQUET:field_id` | Iceberg field id |
| `repark.interval`, `repark.char_varchar`, `repark.collation`, `repark.time_precision` | The type facts Arrow cannot hold |
| `repark.spark_metadata` | A struct field's metadata as one JSON object |
| `variant`, `geometry`, `geography`, `srid` | Spark's own child tags on the `VARIANT` and spatial structs |
