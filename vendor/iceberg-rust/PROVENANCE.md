# Provenance of the vendored Iceberg code

| Fact | Value |
|---|---|
| Source repository | <https://github.com/TRO-Wolf/iceberg-rust> |
| Commit | `10cc46cb368314daa0e7a7d07b58c004469ff51b` (2026-12-13, the head of the fork's `main`) |
| Upstream | [apache/iceberg-rust](https://github.com/apache/iceberg-rust), cut at `7ef4063` (2026-03-10) with the v0.9.1 release (`a78bd0d`, 2026-04-27) merged |
| Licence | Apache-2.0, [LICENSE](LICENSE) and [NOTICE](NOTICE) |

The tree was imported from that commit and then [split into more crates](#split-into-crates).
`make check-iceberg-vendor` compares the tree with the manifest. Do not edit
an imported file without recording it below and running
`python3 scripts/check_iceberg_vendor.py --write`.

## What is here

- The four imported crates RePark names in `[patch.crates-io]`: `iceberg`, `iceberg-datafusion`,
  `iceberg-catalog-glue` and `iceberg-catalog-s3tables`. The fifth, `iceberg-storage-object-store`,
  was written for RePark and replaced the imported `iceberg-storage-opendal`; see
  [One storage layer](#one-storage-layer).
- `iceberg-sketches`, which `iceberg` depends on.
- `iceberg_test_utils`, a dev-dependency of four of those crates.
- Eleven crates split out of `iceberg` here: `repark-iceberg-error`, `repark-avro`,
  `repark-iceberg-io`, `repark-iceberg-format`, `repark-iceberg-expr`, `repark-iceberg-read`,
  `repark-iceberg-scan`, `repark-iceberg-write`, `repark-iceberg-catalog`, `repark-iceberg-txn` and
  `repark-iceberg-maintenance`. A twelfth, `repark-iceberg-doc-names`, only serves documentation tests.
- The root manifest, `Cargo.lock`, `rust-toolchain.toml`, `LICENSE` and `NOTICE`.
- `docs/ENGINE_CONTRACT.md` and `docs/parity/`.
- RePark's own `docs/split-plan.md` and `split/`.

## What was left out

- `crates/catalog/{rest,sql,hms,loader}` and `crates/integrations/{cache-moka,playground}`.
  RePark uses none of them and no kept crate needs them to build or test.
- `crates/examples`, `crates/integration_tests` and `crates/sqllogictest`.
- `dev/`, which holds the Docker services, the Spark fixture generators and the Java oracle
  that the `ICEBERG_INTEROP_*` tests read. Those tests return early without it.
- `task/`, `website/`, `scripts/`, the agent and editor configuration, the workflows,
  the lint configuration, the changelog and the other documents under `docs/`.

Links from the imported documents into those directories are dead here.

## Modified files

| Files | Change | Reason |
|---|---|---|
| `Cargo.toml` | Six lines removed: the members `crates/examples`, `crates/integration_tests` and `crates/sqllogictest`, and the path entries of the HMS, REST and SQL catalogs | They name crates that were left out |
| `crates/iceberg/testdata/interop/manage_snapshots/*/java_evolved.metadata.json` (seven files) | The home directory at the start of `metadata-log[0].metadata-file` became `/workspace` | The original names a developer's machine. `interop_manage_snapshots.rs` compares refs and the current snapshot id, not this field |

Commit `ab08b7aab` (#1652) holds the tree with only these changes. Compare it with the source:

```bash
git clone https://github.com/TRO-Wolf/iceberg-rust fork
git -C fork checkout 10cc46cb368314daa0e7a7d07b58c004469ff51b
mkdir imported && git archive ab08b7aab vendor/iceberg-rust | tar -x -C imported
diff -rq fork imported/vendor/iceberg-rust | grep -v '^Only in fork'
```

The output names the eight modified files, this file and the manifest.

## History of the import

| Date | Source commit | What |
|---|---|---|
| 2026-12-22 | `bc7f07c8941d4c167ebf79232fe6c7ce0139a2b9` | First import. RePark had pinned this commit as a git dependency since 2026-12-12 |
| 2026-12-22 | `10cc46cb368314daa0e7a7d07b58c004469ff51b` | Advanced to the head of the fork's `main` |

The first commit was the head of a fork branch. That branch was cut from the head of an
earlier fork branch, and the earlier one from `b6e578dc`, the commit RePark pinned on
2026-11-13. Between 2026-11-29 and 2026-12-01 thirteen commits landed on the fork's `main`
that neither branch contained, so no RePark pin ever held them. Both branches were later
merged into `main`, so its head holds everything. The second row brings the thirteen commits
in. It changes 31 imported files: 19 modified and 12 new.

| Fork commit | Change | Built by RePark |
|---|---|---|
| `b9ed3116` | An INSERT commit error carries the operation id as context, and a caller can supply the id through `IcebergOperationId`; a reused id is refused. `Error::context_value` reads a context entry | yes |
| `58e83275` | Credentials are replaced by `REDACTED` in storage error text and retry warnings: signed-URL query values, passwords in an endpoint, secrets in a location | yes |
| `8e7358c4` | A location or a listed path whose request path an HTTP client would rewrite (a `.` or `..` segment) is refused. `delete_prefix` lists and deletes entry by entry and refuses an entry outside the prefix | yes |
| `16e88d67`, `b2c8a815`, `3c320af5`, `2d822699`, `d44a5eb1` | Azure Data Lake: the object key is the raw location text, the operator cache is keyed on the whole location, a SAS token goes only to its host, every endpoint is https, a port is kept | no, the `opendal-azdls` feature is off |
| `f1bb9e63`, `980254a4` | This tree's `Cargo.lock` moves to the versions RePark resolves; `sqlx` 0.9.1 in the root manifest | lockfile of the nested workspace only |
| `ebf32186`, `1aef6d8e`, `82a79a66` | Fork documents and CI | `docs/ENGINE_CONTRACT.md` and `docs/parity/GAP_MATRIX.md` only |

Until 2026-12-23 RePark built `iceberg-storage-opendal` with the features `opendal-s3`,
`opendal-fs` and `opendal-memory`. The same error-text and path rules reached Google Cloud Storage
and OSS, which were also off. The crate left with [One storage layer](#one-storage-layer).

## Split into crates

On 2026-12-22 the `iceberg` crate was split into eleven crates, in two parts. What is left of it is a
facade. The [split plan](docs/split-plan.md) gives the layers, the reasons and every item that became
public. Behaviour did not change. Byte identity with the source ended for the files named here.

| Commit | What changed |
|---|---|
| `e41eb97a4`, `4f09d20a2`, `db241edad`, `fc9837248`, `bd8319aeb`, `7a6358994` | Part 1, refactors inside `iceberg`. Items and tests moved between files, so that the later moves touch only paths and visibility |
| `935ca0cb0` | `split/split_crates.py` and `split/moves.tsv` |
| `b75d860a5`, `1bd3b99bd`, `ffc233e54`, `463ad7e7e`, `52aa07140` | One crate each: error, Avro, I/O, format, expressions. The maps of `variant` and `spec/manifest` followed later |
| `a509a4cac` | The second import row, merged. `error.rs` and `io/storage/config/mod.rs` had moved to `crates/error` and `crates/io`, and have its changes there |
| `9db42455a`, `1feeed772`, `13333e612`, `ae9376d64`, `26706abf5`, `ec2a6fc51`, `b3899a736` | Part 2, refactors inside `iceberg` |
| `09375c5eb` | The script and the list of moves, extended to the upper crates |
| `92fc8f72f`, `7ac4a9d6f`, `b122fbd7c`, `8e9302660`, `223db790c`, `8ddf99529` | One crate each: reader, scan, writers, catalog, transactions, maintenance |

- `split/moves.tsv` lists the 480 moved files.
- `split/split_crates.py move` ran `git mv` and rewrote the crate paths. The files were then formatted
  with the `rustfmt` and the settings of the source repository.
- `split/split_crates.py check` compares each moved file with the file before its move. It fails if
  a comment, a literal, an import or a line of code differs beyond crate paths, visibility, the test
  gate and line wrapping. The squash merges of #1651 and #1653 left the commits above out of the
  history of `staging`, so it reads them, and each moved file, from the last commit of the split,
  `32f464044`. GitHub keeps that commit under `refs/pull/1653/head`; fetch it with
  `git fetch origin pull/1653/head`. The check first proves that the crates of the squash
  `f5138762c` equal those of `32f464044`.
- `split/split_crates.py balance ab08b7aab` counts all comments, literals and code in the vendored Rust
  files before the split and now, so it covers the refactors too.
- `crates/iceberg` is the facade: every public path of the source still resolves.
- No Rust file of the source is left in `crates/iceberg/src` except `lib.rs`, `io/mod.rs` and
  `arrow/mod.rs`, which hold re-exports. The integration tests and `testdata/` did not change.
- The crates beside `iceberg` did not change, except for paths in three maps.

## Changes after the split

RePark changed these files for its own work. The paths are those of today.

| Files | Change | Reason |
|---|---|---|
| `crates/integrations/datafusion/src/physical_plan/delete.rs`, `update.rs` and `row_lineage.rs` | Copy-on-write DELETE and UPDATE run over file groups. `cow_scan_stream` became `cow_scan`, which returns the scan | Both passes ran in one task. See [the measurements](../../docs/perf/iceberg-row-level-writes-2026-12-22.md) |
| `crates/integrations/datafusion/src/lib.rs`, `src/physical_plan/mod.rs` and `src/physical_plan/map.md` | The new module, its exports and the map rows | As above |
| `crates/io/src/file_io.rs`, `crates/io/src/lib.rs`, `crates/scan/src/table.rs` and `crates/txn/src/transaction/mod.rs` | `begin_write` on `FileIO` and `Table`. A commit reports to the write attempt when its request is sent, and when the catalog answers with a conflict | A failed or cancelled statement left files behind. See [the rule](../../docs/perf/iceberg-row-level-writes-2026-12-22.md#files-after-a-failure) |
| `crates/integrations/datafusion/src/physical_plan/commit.rs` and `write.rs` | Each execution of an INSERT writes through `begin_write` | As above |
| `crates/format/src/spec/table_metadata_commit.rs` | A version file that exists is read back. Equal bytes are this commit, other bytes a conflict, and a failed read is an unknown outcome | An object store can answer "exists" for the file that the same request wrote |
| `crates/catalog/base/src/catalog/memory/catalog.rs` | A commit whose version file is in place is not called a conflict when the pointer has moved | A conflict must prove that the commit is not in place |
| `crates/io/src/storage/mod.rs` and `storage/local_fs.rs` | `Storage::delete_now`, for storage that deletes without waiting | A cancelled statement cannot wait |
| `crates/io/Cargo.toml` and `crates/io/map.md` | `futures` is a dependency and no longer only a dev-dependency. The map rows | The write attempt deletes several files at a time |
| `crates/integrations/datafusion/tests/shared_puffin_dv/extra.rs` | Three tests that expected files to be left after a failure were replaced by three that expect none | As above |
| `crates/txn/src/transaction/mod.rs` and `staged_table.rs` | `Transaction::do_commit` refuses when the catalog answers with a table of another UUID and Hadoop version names. `hadoop_staged_location` is visible to its parent module | A table that is dropped and created again keeps its directory. A change prepared for the first table names files that went with it. Java refuses with the same text, "Table UUID does not match". See [the design](../../docs/design/drop-table-local-2026-12-22.md#sessions-that-use-the-table-meanwhile) |
| `crates/txn/src/catalog_tests/hadoop_naming_tests.rs` | Two lines at the end name the new test module | As above |
| `crates/catalog/base/src/catalog/table_metadata_cache.rs` and `table_metadata_cache_tests.rs` | `load_or_fetch_table_metadata` returns a failed read with its kind, message, retryable flag and cause (`shared_failure`). Two tests | The error did not say why storage refused the metadata file. See [the design](../../docs/design/catalog-requests-2026-12-22.md#b7-the-cause-of-a-failed-metadata-read) |
| `crates/catalog/base/src/catalog/mod.rs` | The new module and its exports | A statement loads each table once. See [the design](../../docs/design/catalog-requests-2026-12-22.md) |
| `crates/txn/src/transaction/mod.rs` and `commit_status.rs` | The reload in `do_commit` and in `check_commit_status_strict` run under `fresh_load` | Both must read the catalog, never a table the statement holds |
| `crates/catalog/s3tables/src/catalog.rs` | `get_table_pointer` records the location it read; `update_table`, `publish_replace_table` and `drop_table` forget the record; `drop_table` takes the location to evict from it | `DROP TABLE` read the pointer only to evict the cache. `resolve_commit_base` still reads the pointer before every update: a version token alone does not tell a table that was dropped and created again apart. See [the design](../../docs/design/catalog-requests-2026-12-22.md#the-pointer-read-before-the-update) |
| `crates/catalog/glue/src/catalog.rs`, `catalog/caches.rs`, `catalog/replace_publish.rs` and `catalog/test_support.rs` | The same for Glue | As above; Glue numbers the versions of a table that is created again from the start |
| `crates/io/src/write_attempt.rs` and `write_attempt_tests.rs` | A failed statement waits for the storage calls of its attempt that are under way before it deletes its files, and refuses later calls. The writers that the recording storage returns are wrapped, so a late `write` or `close` is refused too. `write`, `write_new` and `close` run as tasks of their own, so a stopped writer task does not abandon a request it sent. Tests over a storage double that holds a call at a gate | A writer that still ran after its statement had failed created its file after the cleanup. See [the note](../../docs/perf/iceberg-row-level-writes-2026-12-22.md#a-writer-that-is-still-running) |
| `crates/integrations/datafusion/src/physical_plan/delete.rs`, `update.rs` and `mod.rs` | A DELETE or UPDATE that changes no row commits an empty `OverwriteFiles` through its write attempt when the session carries `CommitWhenNothingChanges`. The flag is exported | Spark commits an empty `overwrite` for such a statement. See [the design](../../docs/design/row-level-commit-parity-2026-12-22.md#1-a-statement-that-changes-nothing) |
| `crates/txn/src/transaction/row_delta.rs`, `overwrite_files_operation.rs` and `mod.rs` | The operation of a row delta and of an overwrite comes from one function that follows Iceberg 1.11.0: a row delta that only adds data files is `append` | A merge-on-read MERGE that only adds rows was labelled `overwrite`, where Spark writes `append`. See [the design](../../docs/design/row-level-commit-parity-2026-12-22.md#2-the-operation-of-a-row-level-commit) |
| `crates/txn/src/transaction/offset_property_retry_tests.rs` and `stage_only_publish_tests.rs` | The tests that pinned the 1.10.0 label expect `append`, and a staged data-only row delta replays onto a moved head | As above |
| `crates/io/src/write_attempt.rs` and `crates/txn/src/transaction/mod.rs` | A commit that lands tells the write attempt, which forgets the files it recorded until then | A statement that committed once and then failed deleted files of the commit that had landed. See [the note](../../docs/perf/iceberg-row-level-writes-2026-12-22.md#a-commit-that-landed) |
| `crates/scan/src/scan/mod.rs` and `crates/scan/src/scan/context.rs` | `TableScan::plan_files` plans through `plan_stream.rs`. Manifest pruning yields one `ManifestScope` per manifest, and `ManifestFileContext` holds a scope and a sender. `process_data_manifest_entry` and `process_delete_manifest_entry` return their result instead of sending it | Planning decoded every manifest on one processor. See [the measurements](../../docs/perf/iceberg-parallel-planning-2026-12-22.md) |
| `crates/catalog/glue/src/error.rs`, `catalog.rs` and `catalog/caches.rs` | An `EntityNotFoundException` or `AlreadyExistsException` answer becomes the error that the memory catalog gives in its place: `NamespaceNotFound`, `TableNotFound`, `NamespaceAlreadyExists` or `TableAlreadyExists`, with the memory catalog's text and without the SDK's debug text. `drop_table` answers `TableNotFound` when its pointer read finds no table. Tests | The SDK's debug text reached the user as an unexpected error. See [the stand-in design](../../docs/design/catalog-stand-in-2026-12-22.md#8-the-findings-fixed-on-2026-12-23) |
| `crates/catalog/s3tables/src/utils.rs` and `catalog.rs` | The same for `NotFoundException` and `ConflictException`, and `NamespaceNotEmpty` for a namespace that still holds tables. `create_namespace` refuses a namespace property and names it. Tests | As above. The service keeps no namespace property, and the catalog dropped COMMENT, LOCATION and DBPROPERTIES without a word |
| `crates/catalog/glue/src/catalog.rs` and `utils.rs` | The builder no longer requires `warehouse`. A table created without a location in a database without one is refused with Iceberg's text, "Cannot derive default warehouse location, warehouse path must not be null or empty", where an empty warehouse gave the location `/<database>.db/<table>`. Tests | Iceberg's Java `GlueCatalog` registers without a warehouse and needs it only for that create. Spark on the stand-in answers so. See [the stand-in design](../../docs/design/catalog-stand-in-2026-12-22.md#9-names-resolved-as-the-catalog-has-them-now) |
| `crates/maintenance/src/maintenance/rewrite_table_path.rs` and `rewrite_table_path_tests.rs` | Each manifest and position-delete file is staged once, however many snapshots hold it. The manifest list keeps the entry of each manifest, with its snapshot, sequence numbers and first row id, and takes the new path and length. A test | A table bucket refuses a second write of the same key, so the action failed on a table with two snapshots. Java stages each file once and copies the entry of each manifest with its new path |
| `split/split_crates.py` | `check` reads the moved files and their history from the last commit of the split and first compares its crates with the squash on `staging` | The squash merges left the commits of the split out of the history, and `check` stopped on the first file that did not exist before its squash |
| `Cargo.lock` | Brought up to date with the manifests: the packages of the crates left out are gone, the twelve split crates are listed, and no version moved | `cargo metadata --locked` refused the lockfile on `staging` |
| `crates/txn/src/transaction/rewrite_manifests.rs` | `RewriteManifestsAction` implements `Default` through `new` | The split made `new` public for the maintenance crate, and Clippy's `new_without_default` warns on a public `new` without `Default`. It was the one Clippy warning of the vendored workspace apart from the `disallowed_methods` that RePark's `clippy.toml` adds |
| `crates/integrations/datafusion/src/physical_plan/conform.rs` | `strip_nested_metadata_from_column` builds the relabelled column with the checked `build()` instead of `build_unchecked()` | The `unsafe` block did not pass RePark's bar for `unsafe` code: no workload query shows its gain. See [the measurements](../../docs/perf/vendored-unsafe-2026-12-23.md) |
| `crates/write/src/writer/write_defaults.rs` | `relabel_column` builds with the checked `build()`. Where a required list element or map entry has nulls under null or sliced-away rows, which the checked build refuses and this function accepts, it builds a nullable element first and drops the hidden values with `take` | As above. The unchecked build made an array that `validate_full` refuses in that case. See [the measurements](../../docs/perf/vendored-unsafe-2026-12-23.md#behaviour) |
| `crates/integrations/datafusion/src/physical_plan/mod.rs` and `crates/write/src/writer/mod.rs` | Name the two new test modules | As above |
| `Cargo.toml` and the `Cargo.toml` of every crate | `[workspace.lints.rust] unsafe_code = "forbid"`, and `[lints] workspace = true` in every crate but `iceberg-datafusion`, whose manifest denies `unsafe_code` | RePark's workspace lint did not reach this workspace, and a path dependency keeps the lints of its own workspace. See [the measurements](../../docs/perf/vendored-unsafe-2026-12-23.md) |
| `crates/integrations/datafusion/src/lib.rs` | `#![forbid(unsafe_code)]` | The library of `iceberg-datafusion` forbids `unsafe` code like the other crates; its manifest only denies it, for the two tests below |
| `crates/integrations/datafusion/tests/cow_memory_bound.rs` and `tests/shared_puffin_dv/extra.rs` | `#![allow(unsafe_code)]` | The first counts allocations with a global allocator, the second sets and removes an environment variable. Both need `unsafe`; the other tests of the crate stay under the denial |
| `crates/avro/map.md`, `crates/format/map.md` and `crates/format/src/spec/manifest/map.md` | Rows for the files and directories these maps did not name, the manifest codec's among them | Navigation only. No code changed |
| `crates/error/src/error.rs` and `crates/txn/src/transaction/mod.rs` | `Error::with_nothing_committed` and `Error::nothing_committed`: a flag that the text and the kind of the error do not show. A commit answered with an error that carries it tells the write attempt that the commit was refused, as a conflict does | The local catalog finds a version gap before it writes the version file and answers `DataInvalid`, a kind that proves nothing in other catalogs, so the statement kept its files. See [the note](../../docs/perf/iceberg-row-level-writes-2026-12-22.md#why-a-conflict-is-proof) |
| `crates/txn/src/transaction/staged_table.rs` | A staged commit whose version file is refused as a conflict deletes the manifest list and the manifests of each snapshot it added | A replace with rows that lost its version to another commit left both. No version file names them |
| `crates/io/src/storage/local_fs.rs` and `local_fs_tests.rs` | `write`, `writer` and `write_new` create the parent directory again, at most 16 times, while the directory or the file fails with `EEXIST` or `ENOENT` and every entry that exists on the path is a directory. After the last try the error says that another session removed the directory and to run the statement again | A `CREATE TABLE` racing a drop of the same name on a local warehouse answered `Failed to create directory …: File exists` or `Failed to write file …: No such file or directory` |
| `crates/integrations/datafusion/src/physical_plan/expr_to_predicate.rs` and `expr_to_predicate_tests.rs` | A `LIKE` pattern whose prefix holds a backslash is no longer turned into a prefix predicate for the scan | The backslash is the escape character of `LIKE`: the pattern `k1\%` asks for the one value `k1%`. The scan kept only the values that start with `k1\`, so the statement lost rows that Spark answers |
| `crates/integrations/datafusion/src/physical_plan/{commit,commit_order,delete,file_groups,nothing_changed,operation_id,row_lineage,update,write,write_compatibility}.rs`, `src/error.rs`, `src/lib.rs`, `src/physical_plan/mod.rs` and `src/table/mod.rs` | The write logic that names no DataFusion type moved to the `dml` modules of `repark-iceberg-write` and `repark-iceberg-txn`. The plan nodes keep the DataFusion work and turn a `DmlError` into the `DataFusionError` of before with `dml_error`. `task_writer.rs`, `delete_decode.rs`, `delete_position_deletes.rs`, `mor_scan.rs`, `delete_legacy_merge.rs`, `cow_affected.rs` and `snapshot_target.rs` moved whole, with their tests. RePark's import paths are re-exports | The write core needs no DataFusion. No answer, written byte or error changed |
| `crates/integrations/datafusion/src/physical_plan/delete_tests.rs` and `delete_metrics_tests.rs` | The moved tests left with their code. The imports name `iceberg::dml` | As above |
| `crates/write/src/lib.rs`, `src/writer/mod.rs`, `crates/txn/src/lib.rs` and `crates/iceberg/src/lib.rs` | Name the new modules | As above |
| `crates/txn/Cargo.toml` | `arrow-schema` is a dependency and no longer only a dev-dependency | The merge-on-read and copy-on-write scans take an Arrow schema |
| `crates/io/src/{counting_storage,files,hadoop_versions,io_stats,location,no_overwrite_storage,path_escape}.rs`, their `*_tests.rs` and `lib.rs`; `crates/storage/object_store/src/scheme_factory.rs`, `scheme_factory_tests.rs`, `lib.rs` and `Cargo.toml`; `crates/catalog/base/src/catalog/{cache_credential,service_error,service_names}.rs`, `hadoop/` and `mod.rs`; `crates/catalog/base/Cargo.toml` | RePark's local (Hadoop) catalog, the storage wrappers, the I/O counters, the location classifier, the scheme-selected storage factory and the service-error mapping moved here from `crates/repark-iceberg/src/catalog`, with their tests that need no DataFusion. Only paths, visibility, the error type of the location classifier and the cache parts that `HadoopCatalog::new` takes changed. The eight log events of the moved files name their former targets (`repark_iceberg::catalog::hadoop::commit`, `drop` and `publish`, and `repark_iceberg::catalog::service_error`), so a log filter written for the old module paths still matches. The catalog crate depends on `bytes`, `flate2`, `serde` with `derive` and `uuid`, and the object-store crate's tests on `serde_json`, which their dependency closures already held | RePark's own engine will reach Iceberg through crates with no DataFusion in their closure |

Added files, written for RePark:

| File | Purpose |
|---|---|
| `crates/integrations/datafusion/src/physical_plan/file_groups.rs` | Reads and rewrites file groups as DataFusion partitions |
| `crates/integrations/datafusion/src/physical_plan/file_groups_tests.rs` | Its tests |
| `crates/io/src/write_attempt.rs` | Records the files a statement opens and deletes them unless its commit was sent |
| `crates/io/src/write_attempt_tests.rs` | Its tests |
| `crates/txn/src/catalog_tests/version_file_reply_tests.rs` | Commits over a store that loses, delays or falsifies the reply for a version file. `mod.rs` beside it names it |
| `crates/storage/object_store/tests/lost_reply_test.rs` | The S3 client against a local server that stores a put and cuts the reply. It was `crates/storage/opendal/tests/lost_reply_test.rs` until 2026-12-23 |
| `crates/txn/src/catalog_tests/hadoop_recreated_table_tests.rs` | The refusal, and that the other metadata naming keeps its behaviour |
| `crates/integrations/datafusion/src/physical_plan/nothing_changed.rs` | The session flag and the empty commit of a DELETE or UPDATE that changes no row |
| `crates/integrations/datafusion/src/physical_plan/nothing_changed_tests.rs` | Its tests |
| `crates/txn/src/transaction/commit_operation.rs` | The operation of a row-level commit, with its tests |
| `crates/txn/src/transaction/landed_commit_tests.rs` | Two commits in one write attempt, the second refused |
| `crates/catalog/base/src/catalog/commit_freshness.rs` | `fresh_load`, which marks a load that must ask the catalog, and `CommitPointers`, the record of the last pointer read of each table, with their tests |
| `crates/scan/src/scan/plan_stream.rs` | Plans each manifest in a task of its own: at most the planning limit of them run, in an ordered window of four times the limit |
| `crates/scan/src/scan/plan_stream_fixture.rs` | Seeded tables and a storage that counts, delays and fails calls, for its tests |
| `crates/scan/src/scan/plan_stream_tests.rs` | Its tests |
| `crates/integrations/datafusion/src/physical_plan/conform_relabel_tests.rs` | The relabelled scan columns keep their buffers and stay valid, on generated nested columns |
| `crates/write/src/writer/write_defaults_relabel_tests.rs` | The relabelled write columns keep their buffers and stay valid, hidden nulls under a required element are dropped, and a hidden entry that breaks a required field is still refused |
| `crates/write/src/dml/` | `DmlError`, the decoding of `_file` and `_pos`, position pairs, lineage columns, write compatibility, the written-files batch and the copy-on-write file sets, moved from `iceberg-datafusion`, with their tests |
| `crates/write/src/writer/task_writer.rs` | `TaskWriter`, moved from `iceberg-datafusion`, with its tests |
| `crates/txn/src/dml/` | Isolation levels, operation ids, the INSERT commit, the data and delete file writers, the merge-on-read scan and commits, copy-on-write planning and commits, and the empty commit, moved from `iceberg-datafusion`, with their tests |
| `crates/iceberg/src/dml.rs` | Re-exports both `dml` modules |
| `crates/integrations/datafusion/src/dml_error_tests.rs` | Each moved error site still gives its variant and text |

The [split plan](docs/split-plan.md#items-opened-after-the-split) lists the items that this work made public.

## Codec for manifests

On 2026-12-22 manifests and manifest lists got a decoder and an encoder of their own. Until then
they went through `apache-avro` value trees and serde. The written bytes and the public functions did
not change. [The measurements and the design](../../docs/perf/iceberg-manifest-codec-2026-12-22.md)
list every input that the two routes treat differently.

| Files | Change |
|---|---|
| `crates/avro/src/{container,decode,encode,schema,source}.rs` | New: the container, the primitive encodings, a model of the writer schema, and typed sources for its fields |
| `crates/avro/src/{name,ocf}.rs` | The functions on `apache-avro` types moved to `crates/format/src/avro/names.rs`. Two items became visible to the new files |
| `crates/format/src/spec/manifest/codec/`, `spec/manifest_list/codec.rs`, `spec/plan_cache.rs`, `spec/avro_text.rs` | New: the plans, the encoders and the schema text of both files |
| `crates/format/src/spec/manifest/{mod,data_file,entry,metadata,writer,_serde}.rs`, `spec/manifest_list.rs` | The public functions call the codec. The schemas and serde types of the old route are compiled for tests only. Its field schemas moved from `entry.rs` to `entry_schema.rs` |
| `crates/format/src/spec/manifest/{oracle,codec_timing}.rs`, `spec/manifest/differential/`, `spec/manifest_list/{oracle,differential}.rs` | New: the old route as the oracle, the tests that compare both, and the timings |
| `crates/{avro,format,read,write}/Cargo.toml` | `repark-avro` no longer uses `apache-avro`. In `repark-iceberg-format` it is behind the feature `avro-schema`, which the crates for Avro data files enable |

## Scan metrics, exact filters and balanced splits

On 2026-12-23 the scan began to report what it did, to apply in the reader the filters it can
apply exactly, and to deal row groups out to partitions by weight.
[The measurements and the design](../../docs/perf/iceberg-scan-scaling-2026-12-23.md) give the
numbers before and after.

| Files | Change |
|---|---|
| `crates/read/src/arrow/read_metrics.rs` | New: the reader's counters and times, and the stream wrappers that take them |
| `crates/read/src/arrow/{mod,reader,open_parquet,row_filter_plan,pos_apply}.rs` and the footer cache tests | The reader counts files, row groups, pages, rows, bytes and requests, and times opening, decoding and filtering. A predicate whose columns cover most of the projection is applied after decoding instead of through the Parquet row filter |
| `crates/read/src/arrow/row_filter_cover_tests.rs` | New: the tests of that choice |
| `crates/read/src/arrow/{coalesce_stream,coalesce_stream_tests}.rs` | New: the batches a predicate applied after decoding leaves small are joined to the read batch size, in order |
| `crates/read/src/arrow/record_batch_predicate.rs` | A literal is compared with a promoted file column at the wider type, not truncated to the narrower one |
| `crates/format/src/expr/predicate.rs` | Binding `IN` and `NOT IN` drops the literals outside the column's type, as Java's `bindInOperation` does. Before, the reader refused them. A test pins it |
| `crates/scan/src/scan/{prune_counts,sql_exact,sql_exact_tests}.rs` | New: planning counters; the rewrite that makes a filter select exactly the rows where SQL is true, and its truth tables |
| `crates/scan/src/scan/{balance,balance_tests}.rs` | New: whole Parquet files split at their row groups and dealt out as contiguous runs of equal weight |
| `crates/scan/src/scan/{mod,context,incremental,partition_work,bin_pack}.rs` | Planning counts what it prunes; multi-partition planning uses the balanced runs |
| `crates/integrations/datafusion/src/physical_plan/{scan_metrics,exact_filters}.rs` | New: the scan's metrics in `EXPLAIN ANALYZE`, and the answer to physical filter pushdown for the filters the reader applies exactly, which `IcebergTableScan::exact_filters` lists |
| `crates/integrations/datafusion/src/physical_plan/{mod,scan,scan_knobs,expr_to_predicate}.rs` and their tests | Decimal comparisons reach the scan; the setting `iceberg.read_batch_size` |
| `crates/integrations/datafusion/tests/{scan_differential.rs,scan_differential_bed/}` | New: the seeded differential of split, pushed reads against an unpushed single-partition read |
| `crates/integrations/datafusion/tests/scan_metrics_report.rs` | New: the scan's counts on v2 and v3 tables with each kind of delete |
| `crates/integrations/datafusion/src/table/tests.rs` | Cases for the new setting |

## Building and testing

This is a workspace of its own. RePark excludes it and builds the crates as path
dependencies with RePark's lockfile, toolchain and profiles.

`Cargo.lock` lists the crates of this tree and no crate that was left out, so
`cargo metadata --locked` passes. Until 2026-12-23 it was the source commit's file, and no gate
noticed: the workflow runs `cargo metadata` without `--locked` first and checks only that no
new checksum appears, so it prunes a stale lockfile in its checkout before the `--locked` test
runs read it, and the commands below do the same. Twelve
packages resolve to an older patch version here than in RePark's `Cargo.lock`, among them
`bytes`, `serde` and `uuid`. On 2026-12-23 [One storage layer](#one-storage-layer) took 38
packages out of it, among them `opendal`, `reqsign` and the two copies of `quick-xml` they used,
and brought in `iceberg-storage-object-store` and the `quick-xml` 0.39.4 of `object_store`'s
`aws` feature. No version of a package that stayed moved. Test a copy so that the tree stays
equal to the manifest:

```bash
copy=$(mktemp -d)
git archive HEAD vendor/iceberg-rust | tar -x -C "$copy"
cd "$copy/vendor/iceberg-rust"
export RUSTUP_TOOLCHAIN=1.96.0
cargo metadata --format-version 1 > /dev/null
cargo nextest run --locked --workspace --all-features \
  -E 'not (binary(file_io_s3_test) + binary(glue_catalog_test))'
cargo test --locked --workspace --all-features --doc
```

The two excluded test binaries need the Docker services of the source repository.
`file_io_gcs_test` left with `iceberg-storage-opendal`. cargo-nextest refuses a filter that names
a test binary which does not exist, so the filter in the workflow must drop it too.
[The workflow](../../.github/workflows/iceberg-vendor.yml) runs the same commands. These
tests resolve the versions in this `Cargo.lock`, not those in RePark's.

## One storage layer

On 2026-12-23 S3 storage moved from OpenDAL to the `object_store` crate that the engine already
uses. [The inventory](../../docs/design/one-storage-layer-2026-12-23.md) lists every property,
credential source, request, error and retry before and after, and how each was observed.

| Files | Change | Reason |
|---|---|---|
| `crates/storage/opendal/` (24 files) | Removed: the S3, local, memory, Azure, GCS and OSS storages on OpenDAL 0.55 and reqsign 0.16 | RePark built only S3, local and memory. Local and memory are in the io crate |
| `crates/storage/object_store/` | New, written for RePark: `S3StorageFactory`, `S3Storage` and `build_s3_client`, the one place that builds an S3 client for Iceberg storage and for the engine, and `AwsSdkCredentials`, the one bridge from an `aws-config` credential chain to `object_store`. `src/redact.rs` is the former `crates/storage/opendal/src/utils/redact.rs` without the OpenDAL retry interceptor and its tests | One client and one credential chain |
| `crates/storage/object_store/Cargo.toml` | `reqwest` with the feature `rustls-tls`, which OpenDAL turned on | HTTPS trusts the bundled Mozilla roots as well as the system's, as before |
| `crates/storage/object_store/tests/file_io_s3_test.rs` | The former `crates/storage/opendal/tests/file_io_s3_test.rs` on the new factory, without the three tests of the OpenDAL credential loader hook, which left with it | The tests need the Docker services and keep their binary name |
| `Cargo.toml` and `Cargo.lock` | The workspace dependencies `object_store`, `aws-credential-types`, `aws-sdk-sts`, `md-5`, `percent-encoding` and `quick-xml` 0.39 in place of `opendal`; the new crate in place of the old one | As above |
| `crates/catalog/glue/Cargo.toml`, `src/catalog.rs`, `tests/glue_catalog_test.rs`, `crates/catalog/s3tables/Cargo.toml` and `src/catalog.rs` | The default storage factory is `S3StorageFactory` with the scheme `s3a` (Glue) or `s3` (S3 Tables). The comment that named the OpenDAL factory was deleted | As above |
| `crates/catalog/base/src/catalog/mod.rs`, `crates/integrations/datafusion/src/catalog.rs`, `crates/io/src/file_io.rs` and `crates/io/src/storage/config/mod.rs` | Documentation that named `iceberg-storage-opendal` was deleted | It was no longer true |
| `crates/io/map.md` and `crates/iceberg/README.md` | Name the new crate | As above |

