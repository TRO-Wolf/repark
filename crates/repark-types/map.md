# repark-types: Spark's types, schemas and scalar values, and how they map to Arrow

**Ring 0 (foundation) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit F2.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

The logical type of every value RePark handles, as Spark defines it, kept apart from how the value is laid out in
memory. Schemas, scalar values and the table that maps each logical type to an Arrow type live here too.

## What it owns

- **The data type.** Every type of Spark 4.1.2, with the facts Spark keeps on it: decimal precision and scale;
  `char` and `varchar` length; the two timestamp types; the year-month and day-time interval types **with their
  start and end fields**; array element nullability; map value nullability; struct fields in order. The list is
  taken from Spark by measurement, not from memory.
- **Fields and schemas.** A field has a name, a type, nullability, metadata and an optional Iceberg field id. A
  schema is an ordered list of fields.
- **Scalar values.** A typed literal for every type, valid for its type by construction.
- **The printed forms.** The three texts Spark gives a type: the simple string, the catalog string and the SQL
  form. One printer each. Reading a type a user wrote, in DDL or in a cast, is the parser's job: there is one
  grammar, in `repark-parser-spark`, and the reader this crate was first built with leaves it in unit P2b.
- **Zone rules as an interface** (unit P2b). The trait through which a caller supplies a region time zone's
  offsets. This crate ships no time zone data: the session hands the rules in, the parser folds timestamp
  literals with them, and the printers print a timestamp in a region zone with them.
- **The stored form** of a type, a field, a schema, metadata and a scalar value: lossless, read back equal, and
  built on the stored-text machinery of `repark-error`. Every crate that stores a plan or a signature uses it.
- **The Arrow mapping.** For each logical type, the Arrow type that carries it, in both directions, and a second
  table of what Arrow cannot hold on its own (an interval's field range, a `char` length, and the rest), with the
  field metadata that carries each of those facts.

## What must always hold

1. **Logical is not physical.** A Spark type is never compared with or converted to an Arrow type except through
   the mapping table. Two Spark types that share an Arrow type stay different types.
2. **An interval keeps its fields.** The start and end fields of an interval type are part of the type from the
   moment it is parsed until a value is stored. This is the root of the G9-003 failures of 2026-12-05, where
   `INTERVAL '1' DAY` became a month-day-nanosecond value and its field range was lost.
3. **The mapping loses nothing.** A schema mapped to Arrow and back is equal to the original, field ids and the
   facts Arrow cannot hold included. The conversion is unit F2b; until it lands this crate names the metadata
   keys and holds no conversion.
4. **The printed forms are Spark's.** For every type, the three forms equal what Spark 4.1.2 prints.
5. **A scalar value is valid.** A decimal fits its precision; a `char` value has its length; an interval value
   is inside its fields. An invalid one cannot be constructed.
6. **Equality is stated.** There are four comparisons of values and each is named for what it answers: Spark's
   `=`, Spark's `<=>`, grouping equality, and exact identity. Their rules are contract text in
   [src/literal/map.md](src/literal/map.md). A comparison this crate cannot decide, or that Spark refuses to
   make, says so through its type. It never answers as if a collation were binary or a map were a list.
7. **Assignability is not here.** Which type may be stored into or cast to which is a dialect's rule table in
   `repark-semantics-spark`. This crate only says what a type is.
8. **No input can crash it or exhaust it.** A type text, a schema and a value of any size end in a result or an
   error, never in a panic or a stack overflow. Nesting has a stated bound; inside it every operation works on a
   thread's ordinary stack. Time and memory are linear in the size of what was written: no name, nesting depth,
   width or declared length of ordinary size (under 100 kB of text) costs more than 1 GB or ten seconds.
9. **Errors are the engine's.** What this crate refuses is a `repark-error` value with Spark's condition. It
   defines no error type of its own.

## What it may depend on

`repark-error`. Outside the workspace, unit F2b asks the owner by name for the Arrow schema crate, which the
conversion needs; arrow-rs stays by the owner's ruling of 2026-12-06. Nothing else is expected.

## What it must not contain

- Batches, arrays or kernels (a later crate carries data), type coercion or cast rules, or any function.
- A type RePark invents. A type Spark does not have is added only by a ruled decision, recorded here.

## Exit tests

- **F2 (merge class: verifier):** for a generated set of type texts, nested ones included, the three printed
  forms equal Spark 4.1.2's. Every interval field range parses and prints without loss. An invalid scalar value
  is refused. A type text nested as deep as Spark reads is read, and one past the bound is refused, both on an
  ordinary stack.
- **T1:** the stored form of every type and value variant, nested, reads back equal over generated values and
  prints the same twice; a damaged or over-deep text is refused with an error and never a panic; the plan
  spec's printed form does not change by a byte.
- **P2b:** the reader of user-written type texts leaves this crate, and its measured cells become tests of the
  parser's reader.
- **F2b (merge class: verifier), after the owner's word on the Arrow schema crate:** the Arrow round trip
  passes for every type, with field ids, and every interval field range maps without loss.

## Ideas this follows

Spark, which keeps logical types apart from physical ones and fixes an interval's kind when it is parsed; Trino,
whose type signatures are data.

## Layout (unit F2)

| Path | What it holds |
|---|---|
| `src/lib.rs` | The module list and the public re-exports. |
| `src/logical.rs`, `src/logical/tree.rs` | `DataType` and its checked parameters; its `Clone`, `Drop`, `Debug` and `nesting`, all without recursion. |
| `src/collate.rs`, `src/collate/` | `Collation`: the 145 base names of `collations()`, Spark's name reading (linear), the canonical name, decided equality; `suggest.rs` Spark's proposals. |
| `src/columns.rs`, `src/columns/tree.rs` | `Field` with its optional Iceberg `FieldId`, `Schema`, `Metadata`; metadata values without recursion. |
| `src/print.rs` | The printers `type_name`, `simple_string`, `catalog_string`, `sql`, by an explicit stack. |
| `src/zone.rs` | Zone rules as an interface (unit P2b): `ZoneRules`, `RegionRules`, `LocalOffsets`, `Zone`, `Resolved`, `ZoneName`, `SHORT_ZONE_IDS`. |
| `src/compare.rs`, `src/compare/`, `src/fold.rs` | The named comparisons of types; `metadata.rs` Spark's `Metadata.equals`; Java's and `UTF8_LCASE`'s case rules. |
| `src/literal.rs`, `src/literal/` | `Scalar` and its checked values; `text.rs` literal text, `jdk_float.rs` Java's float text, `same.rs` and `same/` the four comparisons ([src/literal/map.md](src/literal/map.md)), `tree.rs` `Literal.sql`, `Clone`, `Drop`. |
| `src/failure.rs`, `src/keys.rs` | The `repark_error::Error` builders and `MAX_NESTING`; the field metadata keys. |
| `src/stored.rs`, `src/stored/` | The stored forms (unit T1): `kind.rs` types and fields, `meta.rs` metadata, `value.rs` scalars; `tests/` the generator and the hostile texts. |
| `tests/cells/`, `tests/fixtures/` | Tests driven by Spark 4.1.2 cells. Unit tests sit beside each module. |

## Notes for the next unit

**The cells.** One cell per line, tab separated, a header row first; every row carries `id`, `spark`
(4.1.2), `settings` and `recorded_utc`; `\t`, `\n`, `\\` escaped, `\N` null, read by `tests/cells/support.rs`.
A type is generator JSON (`{"a": t, "n"}` array, `{"k", "v", "n"}` map, `{"s": [...]}` struct). F2's files:
`printed.tsv`, `scalars.tsv`, `value_text.tsv`, `equality.tsv`. The fix round of 2026-12-07 added `java_fold.tsv`, `lcase_keys.tsv`,
`case_pairs.tsv`, `collated.tsv`, `named_struct.tsv`, `string_equality.tsv`, `interval_parts.tsv`; code points are decimal
(the spell checker reads hex as words). Re-recording is F6's. Round 2's cells are listed in
[src/literal/map.md](src/literal/map.md).

**Errors** are `repark_error::Error` (invariant 9). RePark's own: `REPARK_TYPE_INTEGER_OUT_OF_RANGE` (Spark raises a raw
`NumberFormatException`), `REPARK_TYPE_NESTING_TOO_DEEP` (Spark: a `StackOverflowError` from the type readers;
`FAILED_TO_PARSE_TOO_COMPLEX` from a SQL statement), `REPARK_SCALAR_OUT_OF_RANGE`, `REPARK_SCALAR_TYPE_MISMATCH`,
`REPARK_COLLATION_EQUALITY_UNDECIDED`. Spark's map and grouping refusals are listed in
[src/literal/map.md](src/literal/map.md). `missing_errors_doc` and `missing_panics_doc` are allowed in `lib.rs`.

**Nesting bound.** `MAX_NESTING` is 16,384 array, map and struct levels. Spark 4.1.2 has no bound of its own: it
reads until the JVM stack overflows, and the edge moves with JIT warm-up (measured 2026-12-07, fresh JVMs:
`parseDataType` arrays 750 cold to 8,000 warm, every depth from 9,000 to 16,000 failing, maps 3,000, structs 250 to 750, `parseTableSchema`
arrays 6,000, `fromDDL` arrays 3,000). The bound is about twice the deepest text Spark was seen to read.
The value constructors refuse past it (the type grammar's bound is the parser's `DEPTH_LIMIT`); every operation (printers, comparisons, `Clone`, `Drop`,
`Debug`, `Literal.sql`, value equality) uses an explicit stack, so a deeper type built in code is still safe. Type parts
are shared (`Arc`): `clone` is shallow and a value chain of 16,000 levels takes 52 ms and 12 MB (debug build).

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
A `CHAR(n)` value keeps its text without the padding: `text()` pads on demand, `sql` prints `CAST('a' AS CHAR(n))`.

**Depth-safe leaves (unit T3b).** `stored.rs` gives `DataType`, `Scalar`, `Metadata`, `MetadataValue`, `Field`,
`Schema` and `Collation` `repark_error::deep_leaf!` impls. They are safe at any depth by their own explicit
stacks, so the impl calls their own `Clone`, comparison and `Debug`. This is what lets a plan node hold them
([repark-error's stack notes](../repark-error/src/stack/map.md)).

**The stored form (unit T1).** The plan spec's text for types and values, moved here unchanged and built on
`repark_error::text` (its map has the public items and an example). Public items added: `Text` for `DataType`,
`Field`, `Schema`, `Metadata`, `MetadataValue`, `Collation` and `Scalar`; nothing else.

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
