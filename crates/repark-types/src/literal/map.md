# map — repark-types/src/literal

Scalar values. The crate's contract is in [../../CONTRACT.md](../../CONTRACT.md); the four comparisons of values and the deliberate differences from Spark are sections of it. It was added on 2026-12-07 after two
independent reviews failed the crate on equality.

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
| `MAP` at any depth | refused: `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE` | one group for the same entries in any order: keys are matched by their canonical key (Spark's ordering); when the type holds no string of a collation other than `UTF8_BINARY` (Spark's `isBinaryStable`, hash grouping on the row's bytes), the matched keys must also be equal bit for bit, so a float inside a key keeps its sign and `NaN` payload; otherwise (sort grouping) they are compared by ordering. Floats in map values are normalized either way. |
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
A key type that holds a `MAP` or a `VARIANT` at any depth is refused by `MapValue::new` with `DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE` (`keyType` as Spark prints it; `sqlExpr` is `map(k1, v1, ...)` of the values' `Literal.sql`) before any other check; an empty map of such a type is built, as `CAST(map() AS MAP<MAP<INT, INT>, INT>)` in Spark. A top-level `FLOAT` or `DOUBLE` key is stored normalized (`-0.0` as `0.0`, every `NaN` as the canonical one), as Spark's `ArrayBasedMapBuilder` stores it; the duplicate check and its key text use the key as given. Modelled:
`spark.sql.mapKeyDedupPolicy=EXCEPTION`, the default. Measured and not modelled: `LAST_WIN` keeps the first
key and the last value (`map_policy.last_win.*` in `tests/fixtures/types_cells.*`); a caller that runs under it
dedups before it builds. The duplicate check compares keys by Spark's ordering (a `TreeMap` for array and struct keys): `map(array(0.0D), 1, array(-0.0D), 2)` is refused with key text `[-0.0]` (measured: 32 `EXCEPTION` cells). Under `LAST_WIN` Spark keeps the first key as given (normalized at the top) with the last value (32 cells).

**Recorded difference.** `Scalar::sql` of a `CHAR(n)` or `VARCHAR(n)` value is `CAST('text' AS CHAR(n))` with the
unpadded text (owner ruling, contract above). The cells `char_literal.*` hold Spark's malformed `Literal.sql` and the
value Spark reads back from RePark's text, which is the same value.

**Shared type parts.** An array's element type, a map's key and value types and a field's type are `Arc`s, so a
clone of a type is shallow and a nested value's type shares its parent's parts (a value chain stops at `MAX_NESTING`, 256 levels; `tests/cells/cost.rs` holds chains at the bound under 1 s and 100 MB, and a 16,000-level chain is refused when it is built). `Drop` takes each part out and drops it only when it is the last owner, with
no recursion. A type built from one part used twice (`struct<a: t, b: t>`, 64 times over) is walked once per part by
`nesting` and by the comparisons' type checks; its printed forms are as long as the tree it stands for, as Spark's,
whose type objects share parts the same way. The cost tests are `tests/cells/cost.rs`: each probe runs in a child
process of the test binary and reports its peak memory.

**Other cells of this round.** `tests/fixtures/review_value_pairs.tsv`: the second review's 700 value pairs with Spark's
`=` and `<=>` (its float atoms rewritten in the writer's spelling, the same bits). `metadata_equality.tsv`: 20 cells
of Spark's `Metadata.equals`. `types_cells.*`: duplicate-key texts, key collisions under both dedup policies, and the
`CHAR`/`VARCHAR` literal cells. `collation_names.tsv`: 60 names, read or refused with Spark's proposals.
