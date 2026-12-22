# map.md — crates/format (`repark-iceberg-format`)

Iceberg specification types and their codecs. It depends on [error](../error/map.md),
[avro](../avro/map.md) and [io](../io/map.md).

| Path | What it is |
|---|---|
| `src/spec/` | Schemas ([map](src/spec/schema/map.md)), partition specs, snapshots, table and view metadata, manifests ([map](src/spec/manifest/map.md)), values |
| `src/transform/` | Partition transforms over Arrow arrays |
| `src/expr/` | Predicate types, binding, accessors and the JSON codec ([map](src/expr/map.md)). Evaluators are in [the expression crate](../expr/map.md). |
| `src/catalog/` | Table identifiers, creations, updates, requirements and metadata locations. The `Catalog` trait is in [the catalog crate](../catalog/base/map.md). |
| `src/avro/`, `src/arrow/` | Conversion of an Iceberg schema to and from Avro and Arrow |
| `src/puffin/`, `src/delete_vector.rs`, `src/variant/` | Puffin files, deletion vectors, the variant format ([map](src/variant/map.md)) |
| `src/metadata_columns.rs`, `src/pos_delete_schema.rs` | Reserved columns, the schema of a position-delete file |

- `testdata` is a link to `crates/iceberg/testdata`.
- The dev-dependency `iceberg` is [doc_names](../doc_names/map.md). The documentation examples need it.
- The `test-support` feature opens test helpers to the crates above. Only dev-dependencies set it.
- Layers: [split plan](../../docs/split-plan.md).
