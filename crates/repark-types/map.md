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
   facts Arrow cannot hold included.
4. **The printed forms are Spark's.** For every type, the three forms equal what Spark 4.1.2 prints.
5. **A scalar value is valid.** A decimal fits its precision; a `char` value has its length; an interval value
   is inside its fields. An invalid one cannot be constructed.
6. **Equality is stated.** Whether two types, fields or scalar values are equal is defined here once (float
   `NaN` and signed zero as Spark treats them; field ids and metadata in or out of a comparison by name of the
   comparison), not left to derived equality by accident.
7. **Assignability is not here.** Which type may be stored into or cast to which is a dialect's rule table in
   `repark-semantics-spark`. This crate only says what a type is.

## What it may depend on

`repark-error`. Outside the workspace, unit F2 asks the owner by name for the Arrow schema crate, which the
mapping needs; arrow-rs stays by the owner's ruling of 2026-12-06. Nothing else is expected.

## What it must not contain

- Batches, arrays or kernels (a later crate carries data), type coercion or cast rules, or any function.
- A type RePark invents. A type Spark does not have is added only by a ruled decision, recorded here.

## Exit tests

- **F2 (merge class: verifier):** for a generated set of type texts, nested ones included, the three printed
  forms equal Spark 4.1.2's. The Arrow round trip passes for every type, with field ids. Every interval field
  range parses, prints and maps without loss. An invalid scalar value is refused.

## Ideas this follows

Spark, which keeps logical types apart from physical ones and fixes an interval's kind when it is parsed; Trino,
whose type signatures are data.
