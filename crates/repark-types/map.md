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
  form. One printer each, and one reader for the forms that are read back (a type written in DDL or a cast).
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
6. **Equality is stated.** Whether two types, fields or scalar values are equal is defined here once (float
   `NaN` and signed zero as Spark treats them; field ids and metadata in or out of a comparison by name of the
   comparison), not left to derived equality by accident. A comparison this crate cannot decide, such as two
   strings under a collation it does not implement, says so. It never answers as if the collation were binary.
7. **Assignability is not here.** Which type may be stored into or cast to which is a dialect's rule table in
   `repark-semantics-spark`. This crate only says what a type is.
8. **No input can crash it.** A type text, a schema and a value of any size end in a result or an error, never
   in a panic or a stack overflow. Nesting has a stated bound, at least as deep as Spark 4.1.2 reads; inside the
   bound every operation of this crate, dropping a value included, works on a thread's ordinary stack, and past
   it the answer is an error.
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
- **F2b (merge class: verifier), after the owner's word on the Arrow schema crate:** the Arrow round trip
  passes for every type, with field ids, and every interval field range maps without loss.

## Ideas this follows

Spark, which keeps logical types apart from physical ones and fixes an interval's kind when it is parsed; Trino,
whose type signatures are data.

## Layout (unit F2)

| Path | What it holds |
|---|---|
| `src/lib.rs` | The module list and the public re-exports. |
| `src/logical.rs` | `DataType` and its checked parameters: `DecimalType`, `CharLength`, `TimePrecision`, the interval ranges, the SRIDs. |
| `src/collate.rs` | `Collation`: the 145 base names Spark's `collations()` lists, the specifiers, the canonical name. |
| `src/columns.rs` | `Field` with its optional Iceberg `FieldId`, `Schema`, `Metadata`. |
| `src/print.rs` | The printers: `type_name`, `simple_string`, `catalog_string`, `sql`. |
| `src/read.rs`, `src/read/lex.rs` | The reader: `parse_data_type`, `parse_table_schema`, `parse_ddl` (Spark's `fromDDL`). |
| `src/compare.rs` | The named comparisons of invariant 6. |
| `src/literal.rs`, `src/literal/` | `Scalar` and its checked values; `text.rs` literal text, `jdk_float.rs` Java's float text, `same.rs` value equality. |
| `src/failure.rs`, `src/keys.rs` | `TypeError` with its `Condition`; the field metadata keys. |
| `tests/cells/`, `tests/fixtures/` | Tests driven by the Spark 4.1.2 cells of unit F2's step 0. Unit tests sit beside each module. |

## Notes for the next unit

**The cells.** One cell per line, tab separated, a header row first; every row carries `id`, `spark`
(4.1.2), `settings` and `recorded_utc`. `\t`, `\n` and `\\` are escaped and `\N` is null; the reader is
`tests/cells/support.rs`, standard library only. A type is written as generator JSON: a string is a DDL atom,
`{"a": t, "n": containsNull}` an array, `{"k", "v", "n"}` a map, `{"s": [{"name", "t", "null", "meta"}]}` a
struct. `printed.tsv` holds 3,221 types (a `catalog_string` of `=` equals the `simple_string`; 900 of the 1,500
seeded three-deep types measured were left out for size). `readback.tsv` holds 1,907 texts (5,721 cells) read by
Spark's `parseDataType`, `parseTableSchema` and `fromDDL`; a result is a type or a condition, and
`PY:NumberFormatException` is Spark's raw Java exception, which this crate names
`REPARK_TYPE_INTEGER_OUT_OF_RANGE`. `scalars.tsv` gives `Literal.sql` for 270 values, `value_text.tsv` Java's text for
4,633 doubles, floats, decimals, dates, timestamps and times (a fixed subsample of 18,954 measured, all of which
agreed), `equality.tsv` Spark's six comparisons over the 44 types of `equality_types.tsv`. Re-recording is the recorder's job (unit F6).

**Errors.** Unit F1 has not landed, so `TypeError` holds Spark's condition and its parameters here and moves
to `repark-error` with F1. Conditions RePark adds are named `REPARK_*` (`Condition::repark_name`). Tests compare
the condition only; parameters are filled where they are cheap and are not yet checked against Spark.
`clippy::missing_errors_doc` and `missing_panics_doc` are allowed in `lib.rs`, the engine-crate convention,
because doc comments are banned. The reader refuses with
the conditions of `failure.rs`; a value constructor refuses with `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION`
(decimal), `EXCEED_LIMIT_LENGTH` (`CHAR`, `VARCHAR`), `REPARK_SCALAR_OUT_OF_RANGE` (any other value outside its
type) or `REPARK_SCALAR_TYPE_MISMATCH` (an element of the wrong type).

**Comparisons.** `PartialEq` on `DataType`, `Field`, `Schema` and `Scalar` is `equals_exact`, the strictest
comparison: names, nullability, metadata and field ids. `equals_ignore_field_ids` is Spark's `==`;
`equals_ignore_nullability`, `equals_ignore_case_and_nullability`, `same_type(case_sensitive)` (Spark reads
`spark.sql.caseSensitive`), `equals_structurally(ignore_nullability)` and
`equals_ignore_compatible_nullability` are Spark's functions of the same names. Metadata counts only in the
first two. For values, `equals_exact` compares bits (`-0.0` differs from `0.0`), `equals_null_safe` is Spark's
`<=>` and `equals_sql` Spark's `=` for two values of one type (`NaN` equals `NaN`, `-0.0` equals `0.0`). Two
values of different types (`1.0BD = 1.00BD`) meet only after coercion, which is `repark-semantics-spark`'s.

**The reader** reads every type whatever the settings that refuse a type at analysis (`TIME` without
`spark.sql.timeType.enabled`, the spatial types without `spark.sql.geospatial.enabled`, `CHAR` replaced by
`STRING`): those refusals belong to the analyzer's tables. Only `spark.sql.timestampType` changes what it reads
(`ParseOptions`). A syntax error is raised as found; a semantic refusal waits until the whole text parsed,
because Spark's visitor runs after its parser; an unclosed comment wins over both.

**Literal text.** `Scalar::sql` is Spark's `Literal.sql`. A `TIMESTAMP` prints in UTC (the cells were recorded
with session zone UTC); another zone needs zone rules, which are the kernels'. Float and double text follow
JDK 17's `FloatingDecimal`, which Spark prints and which is not always the shortest form (`2e23` prints
`1.9999999999999998E23`, `Float.MIN_NORMAL` prints `1.17549435E-38`). `VARIANT`, `GEOMETRY` and `GEOGRAPHY`
have only a typed `NULL` scalar; Spark has no literal for them.

**Field metadata keys** (`keys.rs`) for the facts Arrow cannot hold. A key is written on the Arrow field that
holds the value, only when the bare Arrow type would read back as a different Spark type.

| Key | Fact | Shipped crates today |
|---|---|---|
| `PARQUET:field_id` | Iceberg field id | The same key; no translation. |
| `repark.interval` | An interval range other than `YEAR TO MONTH` or `DAY TO SECOND` (`day to hour`) | Not carried: every interval literal is `MonthDayNano` (G9-003). |
| `repark.char_varchar` | `char(n)` or `varchar(n)` | Not carried in Arrow. |
| `repark.collation` | A collation other than `UTF8_BINARY` | Not carried in Arrow. |
| `repark.time_precision` | `TIME(p)` with `p` below 6 | Not carried. |
| `repark.spark_metadata` | A struct field's metadata as one JSON object | Not carried. |
| `variant`, `geometry`, `geography`, `srid` | Spark's own child tags on the `VARIANT` and spatial structs | Spatial types refused. |

The shipped keys `repark.attr`, `repark.display`, `repark.tighten_nulls` and `repark.origin` are plan facts and
do not collide. The measured mapping tables for the conversion unit are in its brief.
