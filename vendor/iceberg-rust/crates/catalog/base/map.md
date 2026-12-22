# map.md — crates/catalog/base (`repark-iceberg-catalog`)

The `Catalog` trait and what every catalog shares. The Glue and S3 Tables catalogs are beside it. It
depends on [scan](../../scan/map.md), because the trait returns a `Table`, and on the crates below.

| Path | What it is |
|---|---|
| `src/catalog/mod.rs` | `Catalog`, `CatalogBuilder`, `Namespace`, `TableCommit` and the plan for loading a commit base |
| `src/catalog/memory/` | The memory catalog, with both ways to name metadata files |
| `src/catalog/lock.rs` | Lock managers |
| `src/catalog/table_metadata_cache.rs` | The cache of parsed table metadata |
| `src/view.rs` | `View`, `ViewCommit` and the two view updates |
| `src/read_tests/` | Tests of the footer cache that load a table from a catalog |

- Identifiers, creations, updates and requirements are in [format](../../format/map.md).
- `TableCommit` takes its changes from [transactions](../../txn/map.md). Do not build one by hand.
- `testdata` is a link to `crates/iceberg/testdata`.
- The `test-support` feature adds helpers for a memory catalog in a temporary directory and a mock of
  `Catalog`. Only dev-dependencies set it.
- Layers: [split plan](../../../docs/split-plan.md).
