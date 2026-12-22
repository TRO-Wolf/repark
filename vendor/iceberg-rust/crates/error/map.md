# map.md — crates/error (`repark-iceberg-error`)

The error type of every vendored Iceberg crate. It depends on no other Iceberg crate.

| File | What it is |
|---|---|
| `src/error.rs` | `Error`, `ErrorKind`, `Result`, `ensure_data_valid!`, and `From` for the errors of Arrow, Parquet, Avro, reqwest and others. The orphan rule keeps those impls here. |

`iceberg` re-exports the same names. Layers: [split plan](../../docs/split-plan.md).
