# map — repark-iceberg/src/catalog

CC-3 (2026-08-30): comments condensed to one line; banners removed; truncated comments rewritten as complete sentences (D-001). Wrapped-line fragments rewritten as complete sentences (D-002). Clippy doc_markdown backticks added.

CC-2 closing-critic remediation: review-round label narration swept from prose; safety and
accuracy contracts restored in condensed form (see the unit ledger's findings dispositions).

## Purpose

Iceberg catalog wiring for DataFusion (v1 `repark-catalog`, ported byte-faithful). Build AWS
Glue (primary) and S3 Tables (secondary) catalogs and register any `iceberg::Catalog` as a
DataFusion `CatalogProvider`, so `glue_catalog.namespace.table` resolves with zero translation.
Source comments retain only API and safety contracts; implementation narration is omitted.

## Contents

- `mod.rs` (v1 `lib.rs`) — `register_iceberg_catalog(ctx, name, catalog)` via
  `build_iceberg_catalog_provider` → [`ReparkCatalogProvider`] (full snapshot at register; a name the
  snapshot lacks is asked of the catalog and kept once the namespace exists; product DDL invalidates
  the touched namespace only at O(1) via `invalidate_catalog_namespaces`). Live list-on-access helpers
  `list_table_names` /
  `list_namespace_names` (no DF snapshot; `CATALOG_LISTING_STRATEGY = "list-on-access"`) power
  the Spark Catalog facade. `refuse_non_empty_namespace_drop` lists tables (then child
  namespaces) and refuses a non-empty drop with Spark's `Namespace <ns> is not empty` text
  before any catalog call — the one helper both SQL doors share
  (**ICE-DROP-NS-1**, 2026-09-19).
  **ICE-VIEWS-1 (2026-09-20):** a non-empty `list_views` also refuses
  (`Contains N view(s).`), so a view-only namespace cannot drop; viewless
  catalogs report empty.
  Module decls + the public re-export list (names unchanged from v1).
  `schema_not_found_on_drop` is Spark's three-sentence `[SCHEMA_NOT_FOUND]` for a drop, shared
  by both doors (verification critic 2026-09-19).
  **WO U5 PR1 round 2 (2026-09-24):** the text is built by `schema_not_found(<quoted name>)`.
  The drop form passes `` `catalog`.`ns` `` and ALTER NAMESPACE passes Spark's single-part
  `` `ns` ``.
- `catalog_ops.rs` — `reregister_catalog_provider(ctx, catalog, name)`: the session
  `refresh_catalog_provider` escape hatch's engine-side adapter (full O(databases) rebuild via
  `rebuild_catalog_provider`). Hoisted MOVE-ONLY from v1 `repark-sql/src/catalog_ops.rs`; the
  rest of that v1 file (P11 refusals, namespace resolution, O(1) reregister helpers) ports with
  the SQL layer in phase 2. No direct tests here — v1 coverage is session-level and ports in
  PR-C.
- `builders.rs` — `memory_catalog(warehouse)` (AWS-free in-memory catalog over a local-FS warehouse),
  `glue_catalog(props)` (primary; checks no prop, and its span records whether `warehouse` is set) and
  `s3tables_catalog(props)` (secondary; `table_bucket_arn` is checked fail-loud, naming the key, before
  construction). The AWS builders pass every prop to the fork's builder. Prop helpers and the
  `iceberg_to_datafusion` error map (`External(iceberg::Error)`, so `classify_datafusion_error` still
  peels Iceberg). Hadoop writes bump `vN.metadata.json` to `v(N+1).metadata.json`. S3 Tables
  `register_table` refuses, naming fork row R126. Catalog-edge spans record **prop key names only**,
  never values. The `catalog.memory_catalog*` spans record `warehouse` through
  `repark_common::redaction::mask_value_credentials`.
  `memory_catalog_cached` wraps `storage_factory_for_location(warehouse)` in a `CountingStorageFactory`
  over `caches.io_counters()`. `glue_catalog_counted(props, caches)` and
  `s3tables_catalog_counted(props, caches)` pass `with_storage_factory(<counting wrapper over the fork
  default>)` and run the builder through `cache_wiring.rs::wire_caches`, which also hands all three
  builders the footer cache. The unsuffixed `glue_catalog` / `s3tables_catalog` pass
  `CatalogCaches::disabled()`. `memory_catalog_cached` delegates to the crate-private
  `memory_catalog_wired(warehouse, caches, props)`, whose extra props are the offline stand-in the scope
  pins drive.
- `io_stats.rs` — **ICE-READ-PERF-0 (2026-09-19):** the Iceberg I/O counters. `IcebergIoCounters`
  holds one pair of relaxed `AtomicU64` (requests, bytes) per operation kind (`IcebergIoOp`:
  exists, metadata/HEAD, whole read, ranged read, footer read, write, delete, list) and per file class
  (`IcebergFileClass`: table metadata JSON, manifest list, manifest, data file, delete file,
  other). `snapshot()` returns an `IcebergIoStats` value (`get` / `by_op` / `by_class` /
  `total`); `reset()` zeroes every cell — a snapshot taken during a reset is not atomic across
  cells, which the bench never needs. `classify_iceberg_path` reads only the path:
  `*.metadata.json[.gz]` is table metadata; an `.avro` in a `metadata/` directory is a manifest
  list when it starts `snap-`, else a manifest; `.parquet` / `.orc` / `.avro` elsewhere is a data
  file unless the name marks deletes (`pos-del*` — RePark's position-delete writer —, `eq-del*`,
  `dv-*` — the fork's DV writer —, or Spark's `*-deletes.*`); a `.puffin` outside `metadata/` or
  with a delete name is a delete file; everything else (`version-hint.text`, a stats puffin) is
  `other`.
  The classifier matches on the lower-cased extension after the `*.metadata.json[.gz]` check;
  `by_op` / `by_class` / `total` saturate instead of wrapping.
  **Round 2 (2026-09-19):** each cell is `#[repr(align(64))]` so no two cells share a cache line
  (8 × 6 cells × 64 B = 3 KiB per session; the concurrent bench mode hammers the data-file cell).
  **Footer vs page** (`ranged_read_op`): a ranged read on a data or delete file whose returned
  bytes END with the Parquet tail magic `PAR1` or the Puffin tail magic `PFA1` is a
  `footer_read`; every other ranged read is a `ranged_read` (on data files: column pages, and a
  page-index or oversize-footer read beyond the prefetched tail). Why this rule: the wrapper
  never learns a file's size (the fork hands the manifest's `file_size_in_bytes` to the Parquet
  reader, not to `Storage::reader`), and a Parquet / Puffin file ends with its magic, so "the read
  ended on the tail magic" is "the read ended at the end of the file" without a HEAD request.
  The fork's footer read is exactly that read: `ParquetMetaDataReader` with the 512 KiB prefetch
  hint fetches `[size − hint, size)` (or the whole file when it is smaller). The rule survives a
  footer cache: with prefetched metadata the reader's first read is a page read and stays a page
  read (a "first read of each reader" rule would count it as a footer). Limits, stated: a page
  range that happens to end on those four bytes counts as a footer (a 2⁻³² event on compressed
  pages; the bed's string columns are lower-case hex and `cat_<n>`, which cannot spell `PAR1`);
  a failed read counts as `ranged_read` with 0 bytes; ORC and Avro data files have no tail magic,
  so all their reads stay `ranged_read`.
- `counting_storage.rs` — **ICE-READ-PERF-0 (2026-09-19):** `CountingStorageFactory` wraps any
  fork `StorageFactory`; the `Storage` it builds (`CountingStorage`) delegates every call to the
  inner storage and records it. One request per `exists` / `metadata` / `read` / `write` /
  `write_new` / `delete` / `delete_prefix` / `list`; a `reader()` open is free and every
  `FileRead::read(range)` on it is one ranged-read (or footer-read) request of the RETURNED length,
  never the requested span; the file class is computed once at `reader()` / `writer()` and kept
  on the wrapper, so the per-read path allocates nothing and classifies nothing; a `writer()`
  records bytes per chunk and one write request at `close`. Bytes count only what a call
  returned or sent. `new_input` / `new_output` hand out `InputFile` / `OutputFile` over a clone of
  the COUNTING storage — over the inner one, every manifest and data-file read would escape (a
  mutation to that shape reds five pins). The fork's `Storage` / `StorageFactory` traits are
  `typetag` traits; the impls write the two hidden `typetag_name` / `typetag_deserialize` items
  by hand (no `typetag` dependency) and serialize as `{"type": …, "inner": <inner>}`; they are
  never registered for deserialization. `glue_default_storage_factory()` (`s3a`) and
  `s3tables_default_storage_factory()` (`s3`) restate the fork defaults
  (`catalog/glue/src/catalog.rs:253`, `catalog/s3tables/src/catalog.rs:235` at fork `43fcd243`) so
  the wrapped factory is byte-identical to today's. A fork repin re-reads those two lines.
- `no_overwrite_storage.rs` — **AWS-ACCEPT-REPLACE-1 (2026-09-27):** `NoOverwriteStorageFactory`
  wraps any fork `StorageFactory`; the `Storage` it builds (`NoOverwriteStorage`) delegates every
  call to the inner storage except `write` and `writer`, which refuse with `Unexpected` when the
  path already exists (`write_new` stays a plain delegate: it is exclusive-create by contract).
  S3 table buckets refuse an in-place metadata rewrite with 412 while local stores accept
  it, so the wrapper reproduces the table-bucket contract on `LocalFs` and the Spark-door OR
  REPLACE pin commits through it. Test-only: no product path builds it.
- `encryption_guard.rs` — **ENC-1 fold 1 (2026-10-09):** the two places every Iceberg write
  passes, guarded by construction. `EncryptionGuardCatalog::install(inner)` wraps a catalog;
  the three builders in `builders.rs` return through it, so every catalog a session holds is
  guarded. Reason: the round-2 lane guarded some forty call sites one by one and the verifier
  walked around them (branch targets, WAP sessions, `run_maintenance`, cherry-pick, the
  micro-batch sink); the owned fork's `IcebergTableProvider` also writes and commits inside
  the fork, where RePark has no call site to guard.
  **File create:** `load_table`, `create_table`, `register_table` and every commit result
  pass `guard_table`. A table whose properties carry `encryption.key-id` comes back with a
  `FileIO` whose storage refuses `write`, `write_new` and `writer`. Every data file, delete
  file, puffin file, manifest, manifest list and stats file of this tree and of the fork is
  opened through the table handle's `FileIO`, so a refused write opens no file and leaves no
  orphan. Reads, `exists`, `list` and deletes pass the answer through, but a service refusal comes
  back as one message with the service's own code and message (`service_error.rs`), and a name the
  service would refuse (`service_names.rs`) is refused before the call; expiry and orphan sweeps
  still run). **The one exception, named narrowly:** a table-metadata JSON file (fold 2 below binds it to
  the table's metadata directory) is written. That is the table-metadata JSON of the
  commits the interim ruling allows (expiry, ref moves, ALTER, UNSET of the key itself); the
  Glue catalog writes it through the base table's `FileIO`. A metadata JSON alone publishes
  nothing: the pointer swap is the commit guard's.
  **Commit:** `update_table` reads the properties of the metadata the commit is about to
  replace (`TableCommit::base_table`, which `Transaction::do_commit` refreshed from the
  catalog in the same attempt and which the catalog's base-location compare-and-swap binds;
  a commit without one loads from the inner catalog). On a keyed base it refuses a commit
  that carries `AddSnapshot`, `SetStatistics` or `SetPartitionStatistics`. Ref-only,
  expiry-only, schema and property commits pass. This closes the stale-handle case: a handle
  loaded before the key was added refuses at commit. `publish_create_table` and
  `publish_replace_table` refuse a staged table that carries the key and has a current
  snapshot (a staged replace inherits the replaced table's properties, so a keyed target
  is seen without a second load; a schema-only CREATE or REPLACE has no current snapshot
  and publishes).
  **Known limit (fork API):** `TableCommit` exposes its updates only through
  `take_updates`, and its builder is crate-private, so a decorator cannot read the updates
  and still forward the commit. The guard therefore reads the variant names from
  the commit's derived `Debug` rendering (fold 2 below made that structural and an
  allow-list). It fails closed, and
  `a_snapshot_commit_refuses_at_the_catalog_for_a_handle_that_is_not_guarded` goes red if a
  fork repin changes that rendering. A `TableCommit::updates()` accessor in the fork would
  replace the match; that is a fork change and is not made here.
  `begin_staged_create` is the one door to `StagedTableTransaction::begin_create`: a
  creation that carries the key gets the guarded `FileIO`, so a CTAS with the key writes no
  data file even without its entry check.
  The refusal is `write::encryption::EncryptedTableRefusal`: one text, built in one function.
  **Fold 2 (2026-10-09), after the re-verify.** Four changes, each with its reason:
  1. **`Debug` is transparent.** The guard renders exactly what the wrapped catalog renders.
     `repark-distributed` (`iceberg_provider.rs::catalog_spec_from_debug`) reads the catalog
     kind from a provider's `Debug` text; the derived rendering
     (`EncryptionGuardCatalog { inner: MemoryCatalog {`) made every distributed Iceberg
     scan encode refuse, on unkeyed tables too. Nothing that reads a catalog's `Debug`
     text can now tell the guard is there.
  2. **The commit classifier reads structure, not text.** The first form searched the
     whole compact rendering for `AddSnapshot {`; a property value or a column comment
     with that text made every later commit on a keyed table refuse, UNSET of the key
     included. `update_variants` now reads the PRETTY rendering (`{:#?}`) line by line:
     the field line `    updates: [` at indent 4, then the head of each list entry at
     indent exactly 8, up to `    ],`. The standard formatter indents everything a nested
     value writes by one more level per nesting, so text inside a variant's fields (and
     the whole base table, which sits under `base_table:`) cannot land at indent 8 inside
     the list, and a `Debug`-escaped string cannot hold a real line break. A rendering
     the reader cannot follow is not metadata-only.
  3. **Allow-list, not deny-list.** On a keyed base a commit passes only if every update
     is in `METADATA_ONLY_UPDATES`; any other name, and any name the fork adds later,
     refuses. The fork's `TableUpdate` at rev `076d5f9` has 23 variants:

     | Variant | On a keyed base | Reason |
     |---|---|---|
     | `SetSnapshotRef`, `RemoveSnapshotRef` | pass | ref moves: branch, tag, rollback, fast-forward |
     | `RemoveSnapshots`, `RemoveStatistics`, `RemovePartitionStatistics` | pass | expiry: entries leave the metadata, files are only deleted |
     | `AddSchema`, `SetCurrentSchema`, `RemoveSchemas` | pass | schema evolution: metadata JSON only |
     | `AddSpec`, `SetDefaultSpec`, `RemovePartitionSpecs` | pass | partition-spec evolution: metadata JSON only |
     | `AddSortOrder`, `SetDefaultSortOrder` | pass | sort order: metadata JSON only |
     | `SetProperties`, `RemoveProperties` | pass | ALTER properties, and UNSET of the key itself |
     | `SetLocation` | pass | location: metadata JSON only |
     | `UpgradeFormatVersion` | pass | format version: metadata JSON only |
     | `AddSnapshot` | refuse | a snapshot has a manifest list and names manifests and data or delete files |
     | `SetStatistics`, `SetPartitionStatistics` | refuse | each registers a statistics file (puffin, Parquet) written in plaintext |
     | `AssignUuid` | refuse | no RePark commit path sends it; not proven, so not listed |
     | `AddEncryptionKey`, `RemoveEncryptionKey` | refuse | key management needs the encryption RePark does not have |

     `every_fork_update_variant_is_classified_and_only_the_named_ones_pass` builds one
     value of each variant and classifies it through two `match` blocks with no wildcard,
     so a fork repin that adds a variant fails to compile until the variant is named.
  4. **The metadata-JSON exception is bound to the metadata directory.** A write passes
     only for a direct child of the table's metadata location (`write.metadata.path`, else
     `<location>/metadata`) whose name ends in `.metadata.json` or `.metadata.json.gz`.
     The bare suffix test let `data/evil.parquet.metadata.json` through. **Limit that
     follows:** the directory is the one of the metadata the handle was loaded with. On a
     catalog that writes commit metadata through the base table's `FileIO` (Glue), a
     commit that MOVES the metadata directory of a keyed table (`SET LOCATION`, a change
     of `write.metadata.path`, a staged replace with a new location) refuses. The memory
     catalog writes through its own `FileIO` and is not affected. Not exercised against
     AWS here.
  `base_is_keyed` holds the "no base table on the commit" branch (it loads from the
  wrapped catalog) so that a pin can reach it: the fork never builds such a commit.
- `files.rs` — **ICE-PROCS-ROUTE-1 (2026-09-19):** `write_text_file(file_io, path,
  contents)` writes one small text object through the table's fork `FileIO`
  (the Spark `rewrite_table_path` copy-plan file list). The helper lives here,
  not in the Spark door, because this crate already carries the buffer-type
  dependency and the door must not gain one for a single write.
- `cache_wiring.rs` — **ICE-CATALOG-CACHE-1 (2026-09-19):** the one place a builder receives the
  session's caches. `CacheWiredBuilder` (crate-private) maps three calls onto the fork's
  inherent methods of `MemoryCatalogBuilder`, `GlueCatalogBuilder` and `S3TablesCatalogBuilder`
  (`with_table_metadata_cache`, `with_shared_object_cache_bytes`,
  `with_cache_credential_context`); `wire_caches(builder, caches, props)` passes the metadata
  handle when the cache is on, the manifest bytes when nonzero, and — only with the metadata
  handle — the credential context `cache_credential_context(props)`, which is the fork's public
  `CacheScope::credential_context_from_props` (selectors only: access key id, profile, assume-role
  ARN / session name / external id; never a secret, never region). No selector → no context →
  the fork's per-instance scope for an injected factory. Why RePark may name the context although
  it injects a factory: its counting factory wraps the fork's own default S3 factory with no
  credential loader, so credentials come from the props alone — the ruling and its evidence are in
  the unit ledger.
  **ICE-FOOTER-CACHE-1 (2026-09-19):** a fourth call, `wire_footer_cache` →
  `with_shared_footer_cache(Arc<ParquetFooterCache>)` (fork PR #316), passed whenever the
  session's footer cache is on. The credential context is now named when EITHER scoped cache
  (metadata or footer) is on: the fork keys a footer by `CacheScope` + data-file path +
  `file_size_in_bytes`, the same scope the metadata cache uses, so a footer-only session must
  separate credential contexts exactly as a metadata session does. The manifest cache stays
  unscoped (one `ObjectCache` per catalog instance).
- `caches.rs` — the session-scoped Iceberg cache handles and their knobs. `CatalogCaches` owns the
  session's `Arc<IcebergIoCounters>` (one set per session, shared by clones; `io_counters()`,
  `io_stats()`, `reset_io_stats()`) and the fork's opt-in `TableMetadataCache`
  (`catalog/table_metadata_cache.rs`), keyed by metadata-file location string. Safety across a commit
  comes from evict-on-commit and evict-on-drop (`MemoryCatalog` drops the pointer it replaced and seeds
  the new one; `drop_table` evicts), not from the uuid in the file name.
  `a_hadoop_pointer_adopted_by_register_table_stays_correct_across_commits` pins a Hadoop pointer adopted
  through `CALL register_table`. The cache never picks the current location: `load_table` still reads the
  catalog pointer, and the cache only skips the body fetch and the re-parse. `CatalogCaches::disabled()`
  turns it off.

  `IcebergCacheSettings::from_config_map` reads `repark.iceberg.metadataCache` (default **true**) and
  `repark.iceberg.metadataCacheEntries` (default 512), each with an underscore alias; a bad value fails
  loud, naming both spellings. `CatalogCaches::new` builds the cache with
  `TableMetadataCache::with_max_entries(entries)` (entries × 64 KiB, so 512 is 32 MiB): a moka cache
  weighed by document bytes, whose evictions show in `metadata_stats().evictions`. `trim()` clears it at
  the statement door (`session.rs::sql_with`), as an explicit clear and not an eviction; `settle()` runs
  moka's pending tasks, `settled_metadata_len()` is the exact count, and `metadata_len()` is approximate.
  `TableMetadataCacheStats` is re-exported from `mod.rs`. The door bounds what a session accumulates
  across commits; within one statement the byte budget bounds large documents, and
  `one_statement_over_many_tables_retains_one_entry_each_until_the_next_door` pins the residue: one entry
  per table the statement names, cleared at the next door.

  `memory_catalog(warehouse)` keeps its v1 signature and builds a private, always-on `CatalogCaches`
  that nothing trims. `memory_catalog_cached(warehouse, caches)` is the session entry, and
  `memory_catalog_cached_with_props(warehouse, caches, props)` is its props-taking twin over
  `memory_catalog_wired`; it passes only the `metadata-naming` prop, and its span never records props,
  which can carry credentials.

  Footer cache: `IcebergCacheSettings::footer_cache_bytes` reads `repark.iceberg.footerCacheBytes`
  (alias `repark.iceberg.footer_cache_bytes`, default `67108864` = 64 MiB, `0` disables), parsed like
  `manifestCacheBytes`. `CatalogCaches` owns one `Arc<ParquetFooterCache>` built `with_max_bytes(bytes)`
  (`None` at `0` and in `disabled()`); `footer_cache()` hands it out and `footer_stats()` returns
  `ParquetFooterCacheStats`. The budget is moka weight over each footer's `ParquetMetaData::memory_size()`,
  not a resident-bytes ceiling. It is per session, so 64 MiB rather than the fork's 256 MiB default. The
  user-facing row lives in `docs/guide/session-and-conf.md` ("Iceberg catalog caches").

  Manifest cache: `repark.iceberg.manifestCacheBytes` defaults to `DEFAULT_MANIFEST_CACHE_BYTES`
  (`33554432`, 32 MiB, the fork's `DEFAULT_CACHE_SIZE_BYTES`); `0` turns it off, and a value that is not
  an integer in `[0, 2^64)` is refused, naming both spellings. It sizes one shared manifest `ObjectCache`
  per memory catalog, set through `MemoryCatalogBuilder::with_shared_object_cache_bytes` in `builders.rs`,
  and every table the catalog materializes carries it. The budget is moka `max_capacity` over entry
  weight; the weigher charges each retained parsed object graph, about 4 KiB per small-manifest table on
  the measured 256-table shape. A budget far below the working set churns, so below about 1 MiB prefer
  `"0"`. The memory catalog assembles a `Table` in three places (`load_table_from_location`,
  `create_table`, `register_table`), all through `table_builder()`, which injects the shared cache. The
  only direct `Table::builder()` is a `#[cfg(test)]` fixture. A new assembly path that bypasses
  `table_builder()` silently un-shares the cache: that is the repin duty, with the delete-manifest pins in
  the Spark tests map as the detector. Correct but uncached: `StaticTable::from_metadata*`, staged create
  and replace transactions, `delete_reachable_files`, and the AWS builders, which have no shared manifest
  cache at this pin. The scan path (`plan_files`) consults the cache; the fork's `transaction/` path loads
  manifests straight from `FileIO`, so DML keeps its commit-side reads, and a bypassing path re-reads and
  never serves stale. Pinned by `test_perf_ice_catalog_io_1.py`.

  Glue and S3 Tables: `glue_catalog_counted` and `s3tables_catalog_counted` receive the session's
  `CatalogCaches` through `cache_wiring.rs::wire_caches`; their effect is unmeasured.

  Creation is not cacheable: `CREATE TABLE` and CTAS read back the metadata document they wrote, so each
  makes one metadata read with the cache on or off.
  touched move in the commits that touched their directories.
- `location.rs` — namespace-location key identity (`NAMESPACE_LOCATION_PROPERTY` `"location"` /
  `NAMESPACE_LOCATION_URI_PROPERTY` `"location_uri"`; `resolve_namespace_location` read
  precedence + `mirror_namespace_location_keys` unidirectional non-clobbering dual-write) and
  scheme-based FileIO selection (`storage_factory_for_location` / `file_io_for_location`:
  `s3://`/`s3a://` → the fork's object_store S3 factory; `file://`/bare **absolute** path → LocalFs;
  anything else — unknown scheme, single-slash typo `s3:/…`, relative/empty path — fails loud,
  never a silent LocalFs).
- `changelog.rs` — **ICE-CHANGELOG-1 (2026-09-20):** `ChangelogTableProvider` serves the
  `t.changes` relation on both doors. It calls the fork's `Table::incremental_changelog_scan`
  plus the fork's new `ChangelogReader`, so the three reserved columns come from ONE definition
  (`iceberg::arrow::changelog_arrow_schema`) and RePark never re-declares a field id. The rows
  are RAW INSERT/DELETE: carryover removal, update images and net changes belong to
  `create_changelog_view`, never to the relation (Java's `SparkChangelogTable` is the same
  shape). `ChangelogWindow.empty` carries Java's two empty-scan short-circuits
  (`noSnapshotsAfter` / `noSnapshotsBetween`). A range holding delete manifests is refused by
  the planner, not here.
  **ICE-CHANGELOG-1 round 1 (2026-09-20):** `scan` probes the fork's `plan_files` first and
  surfaces ONLY a `FeatureUnsupported` refusal at plan time, so the view read raises
  `UnsupportedOperationException` through the existing classifier instead of a mid-stream
  `PySparkException`; every other probe failure stays mid-stream exactly as before, and an
  empty window skips the probe.
- `changelog_view.rs` — **ICE-CHANGELOG-1 (2026-09-20):** `ChangelogViewProvider`, the LAZY view
  `create_changelog_view` registers: it scans its source provider unprojected, applies one
  row transform (passed in as `ChangelogRowTransform` so the Spark-engine semantics stay in
  `repark-spark`), then projects. Lazy because Spark's view is: `QC-MOR` records the CALL
  returning the view name and the delete-file refusal arriving only when the view is READ.
- `incremental_append.rs` — **ICE-CHANGELOG-1 (2026-09-20):** `IncrementalAppendTableProvider`
  serves `format('iceberg').option('start-snapshot-id', …).load(t)`. It calls the fork's
  `Table::incremental_append_scan` directly (never `iceberg-datafusion`), mirroring
  `lineage_columns.rs`: `try_new` builds the scan once so the range validation (Java's
  ``Starting snapshot (exclusive) … is not a parent ancestor of end snapshot …``) fires at
  load, and takes the arrow schema from the `to` snapshot — the schema Spark reads a
  mid-range `ADD COLUMN` with. `AppendWindow.from_exclusive` is Java's exclusive `from`.
  Non-append snapshots inside the range are skipped by the planner, never refused.
- `scan_batches.rs` — **ICE-CHANGELOG-1 (2026-09-20):** the batch plumbing every
  reserved-column provider shares, lifted out of `lineage_columns.rs` so the incremental and
  changelog providers reuse one copy: `conform_batch` / `resolve_projection` (project the
  reader's batch onto the declared schema, cast unsafely-lossless, cache the projection per
  batch schema) and `iceberg_predicate_from_filters` (the equality filters worth pushing into
  the Iceberg scan).
  **MB-1 round 2 (2026-10-07):** the module widened to `pub(crate)` so the
  micro-batch provider reads through the same `conform_batch`; no signature
  or behaviour changed.
  **EMPTY-PROJECTION-COUNT-1 step 1 (2026-10-09):** the caller audit (four
  `conform_batch` readers: changelog, incremental, lineage, micro-batch; the
  metadata-columns copy is separate and already serves empty projections) and
  the red-first pins — three `empty_projection_*` unit tests beside
  `conform_batch`, the provider pin in `microbatch/provider.rs`, and the facade
  pins in `python/repark/tests/iceberg/test_empty_projection_count_1.py`.
  Step 2 (same date): `conform_batch` serves an empty projected schema through
  `RecordBatch::try_new_with_options` with the incoming batch's row count, so
  all four readers answer the empty projection; non-empty projections read
  unchanged.
- `lineage_columns.rs` — **ICE-EVO-DML-1 (2026-09-17):** `scan_lineage_batches` plans the current
  snapshot with the fork's `project_current_schema()` and reads the tasks with
  `ArrowReaderBuilder`, so a `_row_id` read after `ADD COLUMN` / `RENAME COLUMN` with no write
  since answers instead of refusing, and a swapped name reads its own field. Round 2 removed the
  local `current_schema_scan.rs` re-point helper: fork F-EVO-SCAN-1 (#289) owns the semantics now,
  and `write::merge::target_scan` plans its pinned DML scans the same way.
  **V3-COV (2026-09-03):** the scan resolves its field→column projection
  once per batch schema (cached on `Arc::ptr_eq`) instead of a name scan per field per batch, and
  `conform_batch` strict-casts a scanned column
  whose Arrow type differs from the declared field's, so a `_row_id` projection after a widening
  `ALTER COLUMN … TYPE` returns rows instead of raising
  `lineage scan could not rebuild batch`; the ordinary read path already promoted, so the same
  table answered one query and failed its sibling. Registry `V3-COV-2` FIXED.
  **V3-4:** `LineageColumnsTableProvider` serves `_row_id` and
  `_last_updated_sequence_number` on format-v3 **current-snapshot** reads (stored value
  else `first_row_id +` position / file sequence). Simple `col = lit` filters pass through
  to the scan's `with_filter` (`TableProviderFilterPushDown::Inexact` residual still
  applies). Time-travel plus lineage is `V3-ROWID-2` at the SQL rewrite; snapshot-pinned
  scan is the follow-up. `SELECT *` stays user columns because the SQL doors only register
  this provider when a query names the columns.
  V3-COV pins in this file: a scan column left behind by a widening ALTER promotes instead of failing (V3-COV-2); the projection is resolved once per scan schema and reused for every batch; a scan that lost a lineage column names it rather than rebuilding a short batch.
- `metadata_columns.rs` — **ICE-METADATA-COLS-1 (2026-09-20):** `MetadataColumnsTableProvider`
  serves `_file` (Utf8), `_pos` (Int64), `_spec_id` (Int32), `_partition` (the NULLABLE
  union struct) and `_deleted` (non-null Boolean) on current-snapshot reads by handing the
  projected names straight to the fork scan, so the layer serves whatever the fork serves
  and nothing else. The served set is the hard-coded `METADATA_COLUMN_NAMES`. An empty
  projection (a bare `count(*)`) scans empty and keeps the row count instead of refusing.
  v3 tables also advertise the two lineage columns (lineage wins for those two).
  **WO-R2 (2026-09-22):** the served const went 2→3 with the Int32 non-null `_spec_id`
  field (`RESERVED_FIELD_ID_SPEC_ID`); the scan passthrough is unchanged.
  **WO-R3 (2026-09-22):** the served const went 3→4 with the eager union-struct
  `_partition` field (`unified_partition_type`, `RESERVED_FIELD_ID_PARTITION`); every row of
  an unpartitioned table serves a NULL struct, and a row written under a spec that lacks a
  union field serves a non-null union struct with that field NULL (`[["cat", null]]`).
  **mcdel-r1 (2026-09-23):** the served const went 4→5 with the non-null Boolean
  `_deleted` field (`RESERVED_FIELD_ID_DELETED`) placed after `_partition` and before
  the lineage pair; `UNSERVED_METADATA_COLUMN_NAMES` is deleted. The scan passthrough
  is unchanged — `_deleted` reaching the fork's `select` activates its
  include-deleted mode, so merge-on-read delete-file rows surface marked `true`
  while projections without `_deleted` keep today's delete filtering; the scan
  serves `_deleted` wherever the plan needs it (predicate-only, subquery,
  expression, join legs included).
  **mcdel-r4 (2026-09-23):** `append_metadata_fields` skips a reserved field
  (metadata or lineage) whose name the user schema already carries, so a table
  with a user `_file` column serves `SELECT id, _deleted` instead of failing on
  a duplicate field.
  **mcdel-r6 (2026-09-23):** `scan` refuses before building the stream when its
  projection (`None` = every field) reads a user field whose name is in
  `METADATA_COLUMN_NAMES` (`reserved_user_fields_read`, sorted into the schema's
  field order = the table's declaration order), with `DataFusionError::Plan`
  `Table column names conflict with names reserved for Iceberg metadata columns:
  [<names>]. Please, use ALTER TABLE statements to rename the conflicting table
  columns.` (`refuse_reserved_name_collision`, moved here from `repark-core`). This
  is Spark's read-schema rule (`SparkScan` → `validateMetadataColumnReferences`), so
  a reserved word that is not a read of the user column answers.
- `snapshot_metadata_table.rs` — **xo55-mt R1 (2026-09-22):** `SnapshotMetadataTableProvider`
  serves `VERSION/TIMESTAMP AS OF` on a metadata table from the fork's public snapshot-scoped
  `iceberg::inspect` constructors. `metadata_asof_mode` is the per-type ruling both Spark-door
  passes share: the four log-like tables answer the current table, the seven file-like tables
  answer the resolved snapshot (unknown numeric ids answer empty with the normal schema), and
  the five `all_*` tables refuse with Spark's `Cannot select snapshot in table: <TYPE>` text.
  The Arrow schema mirrors the fork `IcebergMetadataTableProvider::try_new` sources, so a
  scoped read and an un-pinned read agree column for column; the scan streams one
  `PartitionStream` and projects each batch, so `count(*)` and partial projections hold.
- `metadata_projection.rs` — **retired at RP-5** (fork F-8 / R169 / R170). The fork honors
  metadata-table `projection` and lists catalog entries only. Pins remain in
  `repark-spark/tests/unit/metadata_tables.rs`.
- `uuid_presentation.rs` — **WO U9-TYPES-1 round-1 fixer (2026-09-26):** the one place that
  turns an Iceberg schema into the presented Arrow schema. `presented_arrow_schema` is the
  fork's `schema_to_arrow_schema` with every `uuid` field (found by its field id, at any
  depth) advertised as `Utf8`, the same mapping the fork applies under `with_uuid_as_string`
  (its helpers are crate-private at `08735de9`, so the mapping and Java's `UUID.fromString`
  parser are mirrored here); `stored_arrow_schema` is its inverse for a writer.
  `convert_uuid_column` is the one batch kernel both ways: `FixedSizeBinary(16)` renders
  canonical lower-case text, text parses to bytes (`DataInvalid => Invalid UUID string: …` on
  bad text, upper case stored lower case), nested struct / list / map children recurse, and
  every other pair falls back to the strict cast. Callers: MERGE (`write/merge/mod.rs` write
  schema, `session_staging.rs` store, `conform.rs::promoted_scan_column` target scan), `INSERT
  OVERWRITE` (`write/overwrite.rs`, `write/partition_overwrite.rs`), `metadata_columns.rs`,
  `scan_batches.rs` (`lineage_columns.rs`, `changelog.rs`, `incremental_append.rs`,
  `microbatch/provider.rs`), and
  repark-spark `describe_column.rs` / `show_table_extended.rs`.
  **WO U9-TYPES-1 round-3 fixer (2026-09-26):** a `Binary` / `LargeBinary` / `BinaryView`
  source into a `uuid` column is decoded as UTF-8 text (invalid sequences become U+FFFD, as
  Java's `new String(bytes, UTF_8)` does) and parsed like `Utf8`, never reinterpreted as the 16
  bytes: sixteen raw bytes refuse `Invalid UUID string: <decoded text>`, a 36-byte canonical
  text stores the uuid, as Spark measured.
- `provider.rs` — `ReparkCatalogProvider` (mutable namespace→schema map) +
  `invalidate_catalog_namespaces` / `drop_catalog_namespace_from_provider` /
  `rebuild_catalog_provider`. Product DDL rebuilds only the touched namespace; empty invalidate
  is a no-op; DROP NAMESPACE is a zero-list map remove; invalidate/drop fail loud when the DF
  catalog name is not registered. Every schema snapshot/refresh **eager-lists** the fork's lazy name directory
  (`freeze_fork_name_directory`, pin `5e7b2e4` — `IcebergSchemaProvider::try_new` no longer
  `list_tables`; first access would otherwise freeze *after* an OOB create and drop T6
  residual). Hosts `NamespaceScopedCatalog` (G17 closed): 14 required
  + 13 of 16 defaulted `Catalog` methods are explicit forwards; 3 composition defaults are
  stated omissions at pin `5e7b2e4` (see crate-root map "Known limitations").
  **U9-TYPES-1 round-2 fixer (2026-09-26):** both catalog constructions (`snapshot_all_schemas`
  and the scoped `build_namespace_schema`) set the fork catalog option
  `IcebergCatalogProvider::with_uuid_as_string(true)` (RP-52 `b61c82b8`, F-UUID-STATIC-1), so
  every resolved `IcebergTableProvider` presents `uuid` as `Utf8` on the current-snapshot scan,
  `INSERT INTO` and the fork-path identity DELETE / UPDATE; the `UuidTextSchemaProvider` shim
  (`uuid_text_schema.rs`) is deleted, its F-UUID-CATALOG-OPTION-1 removal condition met.
- `provider.rs` — **ICE-POST-PUBLISH-OUTCOME-1 (2026-10-28):** `invalidate_catalog_namespaces_after_commit` runs the normal invalidation after a catalog commit. A failed refresh installs an unlisted namespace provider for each named namespace (`unlisted_namespace_schema`, built through `NamespaceScopedCatalog`, so no catalog call) and logs a warning. It returns an error that begins `committed:` only when no deferred provider can be installed. `catalog_ops.rs` is the only caller.
- `live_provider.rs` — `LiveCatalogProvider`, a DataFusion `CatalogProvider` with no name snapshot:
  `schema_names` lists the catalog's namespaces; `schema(name)` asks `namespace_exists` on each lookup
  and returns a schema per name that reads the catalog at each call (`asked` caches those, `registered`
  holds names registered by hand, `SchemaWrap` wraps them). `session_tables/mod.rs` builds it;
  `provider.rs` and `repark-spark`'s `view_ddl/read.rs` downcast to it.
- `service_error.rs` — turns a catalog service's own failure into the message RePark shows:
  `listing_failure`, `load_failure`, `placed_load_failure`, `placed_failure`, `refused_request` and
  `start_failure` restate an `Unexpected` or `DataInvalid` error with the service's code and message
  (its HTTP status when it sends no code). `refused_for_permission` returns the access-denied text;
  `is_absent` and `says_absent` tell a not-found answer from a failure. `UnlistedNamespaces` remembers
  the namespaces whose listing the service refused, and a load failure in one of them is restated with
  its table name.
- `service_names.rs` — `ServiceNames` (Glue or S3 Tables) and the name checks made before a call:
  `absent_table` refuses a table identifier whose namespace is not one part (`Invalid table identifier`);
  for S3 Tables, `absent_namespace` refuses a namespace that is not one part and `nested_namespace`
  refuses hierarchical names. `encryption_guard.rs` makes these checks.
- `unlisted_schema.rs` — `unlisted_schema` builds the namespace schema whose tables are not listed up
  front: `table(name)` asks the catalog for that one table, and `table_names` returns the namespace's last
  listing (kept in `KeptListings`) plus the tables this session has resolved. `TableListing` names what a
  scoped catalog may ask (a full listing, named tables or a presence check); `base_table` drops a
  metadata-table suffix such as `$snapshots`; `schema_over` builds the one-namespace provider. A failed
  listing is warned once per namespace and then shows only the names this session has named.
- [session_tables/](session_tables/map.md) — the session's own record of each Iceberg table it has seen; its own map.
- **PERF-ICE-SCAN-1 (2026-09-05):** `count(*)` folds and small tables scan in parallel,
  both fork-side (F-27) and consumed here through the unchanged `IcebergTableScan` path — no
  code in this directory changed. The fork reads row counts through an empty projection mask,
  reports exact whole-table `partition_statistics` (`total-records` over delete-free planned
  tasks) so DataFusion folds `count(*)`, and re-packs sub-split-size plans to
  `min(split size, max(total/T, 64 KiB))`. MERGE reads through `plan_files` (untouched);
  `_pos`/`_row_id`/empty projections and file-prune-only scans never re-split. The RePark
  pins skip until the RP-14 pin bump carries F-27; the bump is the orchestrator's step, not
  this unit's.
- `hadoop/` — the Hadoop-layout warehouse catalog (`HadoopCatalog`, built by `path_catalog`): each table is a directory of version files under `metadata/`, found through `version-hint.text`. Its files:
  - `mod.rs` — `HadoopCatalog`, its lookups (`find`, `load_once`, `current`) and its metadata, manifest and footer cache handles.
  - `catalog_impl.rs` — the `Catalog` trait for `HadoopCatalog`: namespace, table and view operations.
  - `layout.rs` — `WarehouseLayout`, its directory kinds (`DirectoryKind`), dropped-directory names and path checks (`safe_segment`).
  - `versions.rs` — the metadata file names, the hint read (`read_version_hint`) and the newest listed version.
  - `storage.rs` — `TableStorageFactory` and `TableStorage`; `publish_next_version` writes the next version exclusively.
  - `commit.rs` — the commit path: `publish_beside` writes a new version, and `refuse_version_gap` refuses a commit into a gap.
  - `publish.rs` — `StagedFile::beside`, which stages bytes next to their target; `require` checks the file still has its recorded identity.
  - `drop.rs` — `remove_table`, which unlinks a linked table or sets an own directory aside and discards it.
  - `identity.rs` — `VersionFile`, a version file's stat and header, used to tell whether it is still the same file.
  - `tests.rs` — the `Bed` fixture and catalog-level tests: a second catalog reading the same tables, concurrent commits, version gaps, namespaces.
  - `tests/` — `drops.rs` (drops, links and namespace paths), `lookups.rs` (lookups while a name is dropped or created), `lost.rs` (tables that lost a file), `races.rs` (drops and creates racing commits and staged versions), `recreated.rs` (a dropped and recreated table; a change prepared on the old one is refused).
- [tests/](tests/map.md) — G17 wrapper pins and the file-backed unit battery (all AWS-free): CTAS reality, AWS-builder
  validation + namespace construction, live-list staleness pins, O(1) invalidation pins,
  scheme-selection + key-identity partitions, span secret-hygiene pins, the fork-patch
  proof test (`fork_patch_in_effect_deletefilter_is_public` — names a fork-only public symbol,
  cannot compile against crates.io iceberg 0.9.1), and **RP-1 / C-011** T6 residual pins
  against the fork's lazy name-directory (`full_rebuild_lists_every_namespace` plus the
  three OOB-invisibility tests).

**CTAS reality:** `IcebergSchemaProvider::register_table` is schema-only (rejects a `MemTable`
with data), so CTAS-from-SELECT must be decomposed into `CREATE (cols)` + `INSERT INTO` by the
SQL interception layer (phase-2 door). Locked down by tests here.

## I want to...

| ...do this | go to |
|---|---|
| Register an Iceberg catalog | `register_iceberg_catalog` in `mod.rs` |
| Live list table/namespace names (no DF snapshot) | `list_table_names` / `list_namespace_names` in `mod.rs` |
| Rebuild the DF provider snapshot from the live catalog | `build_iceberg_catalog_provider` / `rebuild_catalog_provider` |
| Invalidate one namespace after product DDL (O(1)) | `invalidate_catalog_namespaces` / `drop_catalog_namespace_from_provider` in `provider.rs` |
| Refresh names after a committed change without failing the statement | `invalidate_catalog_namespaces_after_commit` in `provider.rs` |
| AWS-free catalog for local dev / tests | `memory_catalog(warehouse)` in `builders.rs` |
| Turn the metadata-location cache off, or change its retained-entry bound | `repark.iceberg.metadataCache` / `repark.iceberg.metadataCacheEntries` (`caches.rs`) |
| Turn the shared manifest cache off, or resize its byte budget | `repark.iceberg.manifestCacheBytes` (default `33554432` = on; `0` disables) (`caches.rs`) |
| Turn the Parquet footer cache off, or resize its byte budget | `repark.iceberg.footerCacheBytes` (default `67108864` = on; `0` disables) (`caches.rs`, wired in `cache_wiring.rs`) |
| Pick a FileIO backend by location scheme | `file_io_for_location` / `storage_factory_for_location` in `location.rs` |
| Read / write a namespace's warehouse location | `resolve_namespace_location` / `mirror_namespace_location_keys` in `location.rs` |
| Serve `_row_id` / `_last_updated_sequence_number` on a v3 read | `lineage_columns.rs` (`LineageColumnsTableProvider`); SQL doors call `repark_core::prepare_lineage_sql` |
| Serve `_file` / `_pos` / `_spec_id` on a Spark-door read | `metadata_columns.rs` (`MetadataColumnsTableProvider`); the Spark door calls `repark_core::prepare_metadata_column_sql` |
| Change what `SHOW TABLES` / `information_schema` enumerates | fork `IcebergSchemaProvider::table_names` at pin `00cdde0` (F-8); engine shim retired RP-5 |
| Change credential handling | not here — AWS SDK default chain *inside the fork* |

## Pointers

- Up: [../map.md](../map.md)

## Debug

| Symptom | First check |
|---|---|
| CTAS errors "does not support tables with data" | expected — decompose into `CREATE (cols)` + `INSERT INTO` (SQL layer) |
| Table created after register missing from `SHOW TABLES` | a namespace's table listing is kept until product DDL invalidates it or a full rebuild runs; a table named in SQL is asked of the catalog by name. Facade listing is live (`list_table_names`) |
| Builder returns "requires a non-empty `…` property" | S3 Tables needs `table_bucket_arn`; Glue checks no prop |
| A `load_table` reads `metadata.json` when you expected a cache hit | the location moved (any commit does that) or the entry bound tripped `CatalogCaches::trim`; `ReparkSession::iceberg_metadata_cache_stats` reports hits / misses / body fetches |
| Constructing Glue/S3 Tables in a test without AWS | pin `region_name` so SDK-config load skips the IMDS region probe; creds resolve lazily on first request |
| S3 Tables `301`/region errors | pass explicit `region_name`; ARN region must match SDK region |
| Hang on Glue/S3 catalog with no logs | enable `RUST_LOG=repark_iceberg=info`; expect `catalog.*` span close timings. Span fields are key names only |
| `SHOW TABLES` does not list `t$snapshots` | expected since ADR-0006 — hidden from enumeration on purpose, still queryable as `ns."t$snapshots"` (or the Spark door's `ns.t.snapshots`) |
| A `$`-metadata name reappears in `SHOW TABLES` after a fork repin | the fork changed the synthesized spelling; the filter matches `<base>$<MetadataTableType::as_str()>` exactly. See `crates/repark-iceberg/map.md` "Known limitations" (the repin duty) |
| `SHOW TABLES` lists `a$b$snapshots` (a `$` in the BASE table's name) | closed at RP-1: last-`$` + vocabulary hides it; `a$b` still lists. Inherent residue is a base literally named `foo$files`. Pin: `the_filter_keeps_names_the_fork_did_not_synthesize` |
| `VERSION AS OF` plus `_row_id` is a Schema error | Intended `V3-ROWID-2` at the SQL rewrite (`repark_core::prepare_lineage_sql`). Snapshot-pinned lineage scan is the follow-up, not `try_new_with_snapshot`. |

First checks: `cargo test -p repark-iceberg catalog::`. Escalate to: [../../map.md#debug](../../map.md).

- **EC-9 scrub (2026-08-08, phase-3 PR-5):** pre-existing private fixture/doc literals
  (a team/bucket name fragment) replaced with `example-team` equivalents — outcome-neutral
  (fixtures and their oracles changed together); enumerated in docs/history/port-v2/p3e-facade-ledger.md.

**ICE-RESOURCE-BOUND-1 (U-11, 2026-10-26):** `changelog_view.rs` — `ChangelogViewPartition::execute` drains `execute_stream` of the source plan through `drain_changelog_source` in place of `collect`. Each source batch is charged to the budget as it arrives, so the read refuses above `repark.changelog.max-source-fraction` times the live pool (`ctx.memory_pool()`), before the whole window is held. The key comes from `ReparkWriteConfig` on the session config. Nothing is staged: the changelog read writes no file. A `LIMIT` and a narrow projection do not reduce the charge, because the bound covers the source window, not the result.
