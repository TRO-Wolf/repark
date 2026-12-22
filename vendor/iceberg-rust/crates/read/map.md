# map.md — crates/read (`repark-iceberg-read`)

Reads the files of a scan task into Arrow batches and applies the deletes that belong to it. It does
not plan and does not know tables. It depends on [error](../error/map.md), [avro](../avro/map.md),
[io](../io/map.md), [format](../format/map.md) and [expr](../expr/map.md).

| Path | What it is |
|---|---|
| `src/arrow/` | Parquet, Avro and ORC readers, field-id matching, delete application, lineage columns, the footer cache ([map](src/arrow/map.md)) |
| `src/arrow/partition_values.rs` | Appends and compares partition tuples. The metadata tables use it too. |
| `src/scan/task.rs` | The task types that a planner hands to the reader |
| `src/cache_scope.rs` | The key that keeps cache entries of two catalogs or credentials apart |
| `src/runtime/`, `src/utils.rs` | Spawning on the Tokio runtime, the default parallelism |

- `testdata` is a link to `crates/iceberg/testdata`.
- The `test-support` feature opens the page-pruning fixture to tests of the crates above. Only
  dev-dependencies set it.
- Layers: [split plan](../../docs/split-plan.md).
