# Contract: repark-types

The navigation map of this crate is [map.md](map.md).

## The one job

The logical type of every value RePark handles, as Spark defines it, kept apart from how the value is laid out in
memory. Schemas, scalar values and the table that maps each logical type to an Arrow type live here too.

## What it owns

- **The data type.** Every type of Spark 4.1.2, with the facts Spark keeps on it: decimal precision and scale;
  `char` and `varchar` length; the two timestamp types; the year-month and day-time interval types **with their
  start and end fields**; array element nullability; map value nullability; struct fields in order. The list is
  taken from Spark by measurement, not from memory. Beside them, RePark's two nanosecond timestamp types,
  `TIMESTAMP_NS` (wall clock) and `TIMESTAMPTZ_NS` (instant), which Spark refuses (owner, 2026-12-15).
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
4. **The printed forms are Spark's.** For every type, the three forms equal what Spark 4.1.2 prints. The two
   nanosecond types, which Spark does not have, print RePark's forms.
5. **A scalar value is valid.** A decimal fits its precision; a `char` value has its length; an interval value
   is inside its fields. An invalid one cannot be constructed.
6. **Equality is stated.** There are four comparisons of values and each is named for what it answers: Spark's
   `=`, Spark's `<=>`, grouping equality, and exact identity. Their rules are the section "The four comparisons of values (contract)" of this file. A comparison this crate cannot decide, or that Spark refuses to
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
  is refused. A type text nested to the bound (256 levels, owner, unit DT1) is read, and one past it is refused, both on an
  ordinary stack. Spark reads deeper texts; that is a recorded difference.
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

## The four comparisons of values (contract)

Every row is measured on Spark 4.1.2 and stored as cells; where this text and a cell disagree, the cell is
right and this text is corrected.

| Comparison | Answers | Rules |
|---|---|---|
| `=` | What Spark's `=` returns for two values, or that Spark refuses to compare them | Three-valued: a `NULL` on either side is unknown. It compares values, not the attributes of their types that Spark's `=` ignores: nullability at any level, comments and other metadata, field ids, and the names of struct fields. Floats: `NaN = NaN` is true and `0.0 = -0.0` is true, as Spark answers. A type Spark refuses to compare with `=` (a map; whatever else the measurement shows) is "not comparable", which is not `false` |
| `<=>` | What Spark's `<=>` returns | As `=`, with two `NULL`s equal and one `NULL` unequal |
| grouping | Whether Spark puts two values in one group (`GROUP BY`, `DISTINCT`, a map's key check) | As `<=>` where `=` is defined, and defined on the types `=` refuses when Spark groups them: two maps with the same entries in any order are one group |
| exact | Whether two values are the same value of the same type | Bit for bit: floats by their bits, signalling `NaN`s included; the type compared in full, field ids and metadata included. This is what `==` is, and what a stored form must preserve |

- **Undecided is not unequal.** Under a collation this crate does not decide, the first three comparisons
  answer "undecided", as today. A map is built unless a duplicate key is decided; every map Spark builds can be
  built here, under any collation.
- **Refusals are Spark's.** A duplicate map key and a null map key are refused with Spark's conditions.
- **The type comparisons follow the same rule:** each named comparison of types equals the Spark function it
  is named for, metadata values included (numbers compare as Spark's metadata compares them).

## Deliberate differences from Spark (owner, 2026-12-07)

- `Literal.sql` of a `CHAR` or `VARCHAR` value: Spark 4.1.2 prints a malformed text (`'a  ')`). RePark prints
  valid SQL that reads back to the same value. The cell records both texts.
- A type nested past 256 levels (owner, 2026-12-08, unit DT1): Spark 4.1.2 reads it until its JVM stack overflows
  (every shape at 257 levels, arrays to 1,000 when warm). RePark refuses it with `REPARK_TYPE_NESTING_TOO_DEEP`.
  The limit on plans and expressions is another constant and stays 4,096. Cells:
  `repark-parser-spark/tests/types/nesting.rs::a_type_spark_reads_past_256_levels_is_refused_divergence`.

## Open cards

Rated by the rule in [the build plan](../../docs/engine/build-plan.md#two-gates-for-the-rule-tables). A card is
closed before the switch of a statement kind that can reach it.

| Card | Kind | What |
|---|---|---|
| DT1-C1 | refuses where Spark answers | The parser counts an empty `STRUCT< >` written with a space as a level; the stored form and `nesting()` do not. 256 arrays around it are refused. |
| DT1-C2 | error text | A type, schema or NULL literal built in code past 256 levels is written to the stored form and then refused on read as `INTERNAL_ERROR`. |
| DT1-C3 | other | A catalog schema past 256 levels is not checked at the catalog door: some statements bind it and others refuse it. No crash; at most 48 ms at 5,000 levels in a debug build. |
| DT1-C5 | not measured | `from_json` with a schema string nested past 256 parses; whether analysis refuses it is not measured. |
