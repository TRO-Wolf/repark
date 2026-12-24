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
| `src/catalog/cache_credential.rs` | `cache_credential_context`: the credential selectors of a props map (access key id, profile, assume-role ARN, session name, external id), as a cache scope. It never returns a secret or the region. |
| `src/catalog/service_error.rs` | Restates a catalog service's failure with the service's own code and message: `listing_failure`, `load_failure`, `placed_failure` and the other restating helpers. `refused_for_permission` returns the access-denied text, and `is_absent` and `says_absent` tell a not-found answer from a failure. `UnlistedNamespaces` remembers the namespaces whose listing was refused. |
| `src/catalog/service_names.rs` | `ServiceNames` (Glue or S3 Tables) and the name checks made before a call. A table identifier needs one namespace part. S3 Tables also refuses a namespace that is not one part and a hierarchical name. |
| `src/catalog/hadoop/mod.rs` | `HadoopCatalog`: each table is a directory of version files under `metadata/`, found through `version-hint.text`. Its lookups (`find`, `load_once`, `current`) and its metadata, manifest and footer cache handles. |
| `src/catalog/hadoop/catalog_impl.rs` | The `Catalog` trait for `HadoopCatalog`: namespace, table and view operations. |
| `src/catalog/hadoop/layout.rs` | `WarehouseLayout`, its directory kinds, the dropped-directory names and the path checks (`safe_segment`). |
| `src/catalog/hadoop/storage.rs` | `TableStorageFactory` and its storage. `publish_next_version` writes the next version exclusively. `staged_version_gap` reports a gap. |
| `src/catalog/hadoop/commit.rs` | The commit path: `publish_beside` writes a new version, and a commit into a version gap is refused. `custom_location_refusal` refuses a table location that is not the table's own path. |
| `src/catalog/hadoop/publish.rs` | `StagedFile`: stages bytes beside their target, checks that the file still has its recorded identity, then publishes or replaces it. |
| `src/catalog/hadoop/drop.rs` | `remove_table`: unlinks a linked table directory, or sets an own directory aside and discards it. |
| `src/catalog/hadoop/identity.rs` | `VersionFile`: a version file's stat and header, used to tell whether it is still the same file. |
| `src/catalog/hadoop/tests.rs` | The `Bed` fixture and catalog-level tests: a second catalog reading the same tables, concurrent commits, version gaps, names and directories. |
| `src/catalog/hadoop/tests/drops.rs` | Drop tests for links, namespace paths and interrupted drops (unix only). |
| `src/catalog/hadoop/faulty_storage_tests.rs` | Test-only storage that fails a chosen read or write, or hangs a chosen write. |

- Identifiers, creations, updates and requirements are in [format](../../format/map.md).
- `TableCommit` takes its changes from [transactions](../../txn/map.md). Do not build one by hand.
- `testdata` is a link to `crates/iceberg/testdata`.
- The `test-support` feature adds helpers for a memory catalog in a temporary directory and a mock of
  `Catalog`. Only dev-dependencies set it.
- Layers: [split plan](../../../docs/split-plan.md).
