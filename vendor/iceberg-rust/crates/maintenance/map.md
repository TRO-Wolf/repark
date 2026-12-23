# map.md — crates/maintenance (`repark-iceberg-maintenance`)

Table maintenance: snapshot expiry, orphan and dangling file removal, rewrites of data files,
manifests and delete files, statistics, file import. It depends on [txn](../txn/map.md) and the
crates below that one, and on `iceberg-sketches`.

| Path | What it is |
|---|---|
| `src/maintenance/` | One module for each action, and `ActionsProvider` ([map](src/maintenance/map.md)) |

- The dev-dependency `iceberg` is the facade, for two documentation examples. Unit tests must not use
  it: they would see each type twice.
- Layers: [split plan](../../docs/split-plan.md).
