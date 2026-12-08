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

## How the four comparisons are built (fix round 2, 2026-12-07; notes, not contract)

| Comparison | Method | Answer type |
|---|---|---|
| `=` | `Scalar::equal_to` | `Equality`: `Equal`, `Unequal`, `Unknown` (a `NULL` on top), `Undecided(collation)`, `NotComparable(error)` |
| `<=>` | `Scalar::equal_null_safe` | `Equality`, never `Unknown` |
| grouping | `Scalar::same_group` | `Equality`, never `Unknown` |
| exact | `Scalar::is_identical`, and `==` | `bool` |

`Equality::into_result` gives the old shape (`Ok(Some(b))`, `Ok(None)`, or the refusal as an `Err`). The three old
methods (`equals_exact`, `equals_null_safe`, `equals_sql`) are gone. Code: `same.rs` (the comparisons), `same/key.rs`
(the canonical key of a map key, the duplicate check, the key text of `DUPLICATED_MAP_KEY`).

**What Spark does, by type class** (measured on Spark 4.1.2 with the recorder, `tests/fixtures/comparisons.*`:
1,100 pairs, 3,300 answers, every type class, nesting to three; plus `boundary.*` cells; each pair is a temporary
view made by the cell's setup, so a question and Spark's summary of a refusal stay short; the grouping cell joins its
count rather than nesting it, so a refusal at run time comes unwrapped and is the same on every run):

| Type class | `=` and `<=>` | Grouping |
|---|---|---|
| Atomic types, `NULL`, `ARRAY`, `STRUCT` of them | compared; a nested `NULL` equals a nested `NULL`; floats: `NaN` equals `NaN`, `0.0` equals `-0.0` | as `<=>` |
| `MAP` at any depth | refused: `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE` | one group for the same entries in any order (keys matched by their canonical key) |
| `INTERVAL` (calendar) at any depth | refused: `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE` | field by field (1 month and 30 days are two groups); refused with `DATATYPE_CANNOT_ORDER` at run time when the type also holds a string of a collation other than `UTF8_BINARY` (Spark then groups by sorting) |
| `VARIANT` at any depth | refused: `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE` | refused: `GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE` |
| `GEOMETRY`, `GEOGRAPHY` (typed `NULL` only here) | compared (atomic) | as `<=>` |
| Strings under ICU collations | Spark answers; here `Undecided` unless the texts are identical after `RTRIM` | the same |

**Types.** Equal values whose types differ only in nullability, metadata, field ids or struct field names (any case)
are equal: the check is `equals_structurally(.., true)`, Spark's `BinaryComparison.sameType`. A different field count
or leaf type (`1 = 1L`, `DECIMAL(3,1)` against `DECIMAL(4,2)`, `INTERVAL DAY` against `INTERVAL HOUR`, two
collations) is `NotComparable(DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES)`: that is Spark's `EqualTo` check itself; in SQL
Spark's analyzer first casts both sides to one type (`boundary.*` cells: `true` for the four leaf cases, refused for the
field count), and that cast is `repark-semantics-spark`'s rule, not this crate's. Grouping of two values of different
types is `NotComparable(REPARK_SCALAR_TYPE_MISMATCH)`: Spark never groups values of two types.

**Exact identity** compares the two types with `DataType::equals_exact` (field ids and metadata by bits) and every leaf
bit for bit: `f32` and `f64` by their own bits (a signalling `NaN` is not a quiet one), maps in entry order. A
nested value's type must equal its slot's declared type exactly (`conforms` uses `equals_exact`), so the top types
decide the nested ones.

**Maps.** `MapValue::new` refuses a `NULL` key with `NULL_MAP_KEY` and a duplicate with `DUPLICATED_MAP_KEY`, key by
key in order as Spark's `ArrayBasedMapBuilder`, with the later key's text (Java's `toString` of the internal value:
`1.0E20`, `NaN`, `-0.0`, `1.50`, days for a `DATE`, microseconds for a `TIMESTAMP`, `[1,x]` for a struct,
`1 years 2 months 3 days` for a calendar interval; a `BINARY` key prints `[B@` and its length, where Spark prints a JVM
object address). The check hashes each key's canonical key (floats normalized, `UTF8_LCASE` by its lowercase key,
`RTRIM` trimmed), so it is linear; under an ICU collation only identical texts are a decided duplicate, so every map
Spark builds is built, and a map Spark refuses for `'a'` and `'A'` under `UNICODE_CI` is built here (contract).
A key type that holds a map is refused by Spark (`DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE`, measured); `MapValue::new`
does not check it, and such a key's inner maps are compared in entry order. Modelled:
`spark.sql.mapKeyDedupPolicy=EXCEPTION`, the default. Measured and not modelled: `LAST_WIN` keeps the first
key and the last value (`map_policy.last_win.*` in `tests/fixtures/types_cells.*`); a caller that runs under it
dedups before it builds.

**Recorded difference.** `Scalar::sql` of a `CHAR(n)` or `VARCHAR(n)` value is `CAST('text' AS CHAR(n))` with the
unpadded text (owner ruling, contract above). The cells `char_literal.*` hold Spark's malformed `Literal.sql` and the
value Spark reads back from RePark's text, which is the same value.

**Shared type parts.** An array's element type, a map's key and value types and a field's type are `Arc`s, so a
clone of a type is shallow and a nested value's type shares its parent's parts (a value chain of 16,000 levels: 52 ms
and 12 MB, debug build; it was 12.6 GB). `Drop` takes each part out and drops it only when it is the last owner, with
no recursion. A type built from one part used twice (`struct<a: t, b: t>`, 64 times over) is walked once per part by
`nesting` and by the comparisons' type checks; its printed forms are as long as the tree it stands for, as Spark's,
whose type objects share parts the same way. The cost tests are `tests/cells/cost.rs`: each probe runs in a child
process of the test binary and reports its peak memory.

**Other cells of this round.** `tests/fixtures/review_value_pairs.tsv`: the second review's 700 value pairs with Spark's
`=` and `<=>` (its float atoms rewritten in the writer's spelling, the same bits). `metadata_equality.tsv`: 20 cells
of Spark's `Metadata.equals`. `types_cells.*`: duplicate-key texts, key collisions under both dedup policies, and the
`CHAR`/`VARCHAR` literal cells. `collation_names.tsv`: 60 names, read or refused with Spark's proposals.
