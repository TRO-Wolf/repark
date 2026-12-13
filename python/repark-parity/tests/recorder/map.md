# map — python/repark-parity/tests/recorder

## Purpose

Unit tests of the Spark recorder ([../../src/repark_parity/recorder/map.md](../../src/repark_parity/recorder/map.md)).
They need no Spark and no JVM, so `make py-test` runs them.

## Contents

| File | Pins |
|---|---|
| `test_recorder_form.py` | escaping as the Rust reader's; request checks (kind, entry, read, order, duplicates, the final line feed); a sealed answer checks and any edit or a deleted digest fails; stale, missing and orphan answers; an unchanged answer keeps its bytes and a changed one prints both; blocks split on line feeds only |
| `test_recorder_binding.py` | the `binding` kind over fake JVM nodes: columns by ordinal, each extraction step, the relation under the projections and filters, an aggregate's group and call lines (DISTINCT too) and a sort key seen through an aggregate, a Generate and a Range leaf, `binding` as a request kind |
| `test_recorder_typing.py` | the `typing` kind over fake JVM nodes: templates name the population columns, casts with their type and mode, a cast over an operator that changes nothing dropped, a refusal as condition and sorted parameters, `typing` as a request kind |
| `test_recorder_values.py` | signed zero kept; shortest float text and NaN bits; Spark order kept only when the query sorts; Spark's sort rule; a setting at its default is not recorded; the stored forms of types and values; exact unscaled decimals |
| `test_recorder_generator.py` | the same seed and count give the same bytes (through the CLI); two seeds draw different calls; 4,000 draws hold every declared name and count; ids, kind, entry and the `FROM p` question; every kind and type drawn; type names build values and SQL; a nullable column through the second branch; a TIME argument's setting; one request per corpus form; an unknown type refused; the aggregated family (every shape, 400 distinct statements, each declared aggregate once per type, the same bytes twice), the generated family |

## Pointers

- Up: [../../map.md](../../map.md) (linked from the package map: the tests map is at its line ceiling)
