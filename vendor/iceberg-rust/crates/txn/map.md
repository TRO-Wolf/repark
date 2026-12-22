# map.md — crates/txn (`repark-iceberg-txn`)

Transactions: the update actions, conflict validation, commit retry and commit status. It depends on
[catalog](../catalog/base/map.md), [write](../write/map.md) and the crates below them.

| Path | What it is |
|---|---|
| `src/transaction/` | `Transaction` and one module for each action ([map](src/transaction/map.md)) |
| `src/delete_vector_container.rs`, `src/delete_vector_container/` | Replaces the deletion vectors that one commit touches. It reads the snapshot of a table and writes Puffin files. |
| `src/delete_vector_lookup.rs` | The live deletion vectors of a table, by data file |
| `src/{format,read,scan,write,catalog}_tests/` | Tests of those crates that need a transaction |

- `testdata` is a link to `crates/iceberg/testdata`.
- Layers: [split plan](../../docs/split-plan.md).
