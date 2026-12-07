# map — repark-types/src/literal

Scalar values. The crate's contract is in [../../map.md](../../map.md); the section below is part of it
(invariant 6) and is written by the orchestrator, not by a builder. It was added on 2026-12-07 after two
independent reviews failed the crate on equality.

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
