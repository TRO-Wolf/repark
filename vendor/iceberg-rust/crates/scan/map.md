# map.md — crates/scan (`repark-iceberg-scan`)

`Table`, scan planning and the metadata tables. It depends on [read](../read/map.md) and the
crates below that one.

| Path | What it is |
|---|---|
| `src/table.rs` | `Table`, its builder and `StaticTable`. `table.scan()` and `table.inspect()` are inherent methods, so the scan builders and the metadata tables are in the same crate. |
| `src/scan/` | Snapshot selection, manifest planning, split and bin-pack, incremental and changelog scans ([map](src/scan/map.md)) |
| `src/inspect/` | Metadata tables ([map](src/inspect/map.md)) |
| `src/delete_file_index.rs` | Which delete files apply to a data file |
| `src/object_cache.rs`, `src/cache.rs` | The cache of manifests and manifest lists, and the traits for one from outside |
| `src/events/`, `src/metrics/` | Scan and commit events, scan metrics |
| `src/output_spec.rs` | The partition spec that a write uses. `iceberg::writer` exports it. |
| `src/read_tests/` | Tests of the reader that load a `Table` |

- The scan task types are in [the reader](../read/map.md): `iceberg::scan` exports both.
- `testdata` is a link to `crates/iceberg/testdata`.
- The dev-dependency `iceberg` is [doc_names](../doc_names/map.md), for one documentation example.
- The `test-support` feature opens the event test lock and one scan helper to tests of the crates
  above. Only dev-dependencies set it. While it is on, an event reaches a listener only on a thread
  that holds the lock.
- Layers: [split plan](../../docs/split-plan.md).
