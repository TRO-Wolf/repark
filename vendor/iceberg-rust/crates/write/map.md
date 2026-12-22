# map.md — crates/write (`repark-iceberg-write`)

Writes data files, position and equality deletes and deletion vectors. It does not know tables,
snapshots or commits. It depends on [read](../read/map.md) and the crates below that one, not on
[scan](../scan/map.md).

| Path | What it is |
|---|---|
| `src/writer/` | The writer traits, file writers for Parquet, Avro and ORC, partitioning, locations and metrics ([map](src/writer/map.md)) |
| `src/arrow/` | Splits a batch by partition, computes partition values, projects batches, counts NaN values |
| `src/read_tests/` | Tests of the reader that need a file from these writers |

- It uses [the reader](../read/map.md) for the conversions between Arrow and Iceberg values and to
  read a Parquet footer.
- `iceberg::writer::resolve_output_spec` comes from [scan](../scan/map.md), because it takes a table.
- The deletion-vector container is in [txn](../txn/map.md), because it reads a snapshot.
- The dev-dependency `iceberg` is the facade. The documentation examples use a catalog and a
  transaction. Unit tests must not use it: they would see each type twice.
- Layers: [split plan](../../docs/split-plan.md).
