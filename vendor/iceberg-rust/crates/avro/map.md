# map.md — crates/avro (`repark-avro`)

Avro code that knows nothing of Iceberg types. It depends on [the error crate](../error/map.md).

| File | What it is |
|---|---|
| `src/ocf.rs` | Reads the header of an object container and repairs field names in its schema |
| `src/name.rs` | Java's rules for Avro names, and the names Iceberg writes |

- Iceberg schema to Avro schema: `crates/format/src/avro/`.
- Its tests need schemas and manifests: `crates/format/src/avro/f_avro_name_1_ocf_tests.rs` and
  `crates/iceberg/src/format_tests/f_avro_name_1_tests.rs`.
- Layers: [split plan](../../docs/split-plan.md).
