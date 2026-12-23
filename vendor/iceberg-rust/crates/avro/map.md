# map.md — crates/avro (`repark-avro`)

Avro code that knows nothing of Iceberg types. It depends on [the error crate](../error/map.md).

| File | What it is |
|---|---|
| `src/ocf.rs` | Reads the header of an object container and repairs field names in its schema |
| `src/name.rs` | Java's rules for Avro names, and the names Iceberg writes |
| `Cargo.toml` | Crate manifest: the `test-support` feature and the dependencies on flate2, rand, the error crate, serde_json and zstd |
| `src/container.rs` | Reads Avro object container files, decompressing their blocks, and writes them through `ContainerWriter` |
| `src/decode.rs` | Binary Avro decoder: varints, strings, and the `invalid` error helper the other source modules use |
| `src/encode.rs` | Binary Avro encoders for longs, bytes and optional values, appended to a byte vector |
| `src/lib.rs` | Crate root: declares the container, decode, encode, name, ocf, schema and source modules |
| `src/schema.rs` | Parses Avro writer schemas from JSON into a node tree, keeping the Iceberg field-name property and uniquified names |
| `src/source.rs` | Matches a writer schema's fields to the fields a reader wants, so each record is read into the reader's shape |

- Iceberg schema to Avro schema: `crates/format/src/avro/`.
- Its tests need schemas and manifests: `crates/format/src/avro/f_avro_name_1_ocf_tests.rs` and
  `crates/txn/src/format_tests/f_avro_name_1_tests.rs`.
- Layers: [split plan](../../docs/split-plan.md).
