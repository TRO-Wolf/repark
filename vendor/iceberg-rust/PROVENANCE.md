# Provenance of the vendored Iceberg code

| Fact | Value |
|---|---|
| Source repository | <https://github.com/TRO-Wolf/iceberg-rust> |
| Commit | `bc7f07c8941d4c167ebf79232fe6c7ce0139a2b9` (2026-12-12) |
| Upstream | [apache/iceberg-rust](https://github.com/apache/iceberg-rust), cut at `7ef4063` (2026-03-10) with the v0.9.1 release (`a78bd0d`, 2026-04-27) merged |
| Licence | Apache-2.0, [LICENSE](LICENSE) and [NOTICE](NOTICE) |

Every file here except this one, `MANIFEST.sha256` and the files listed as added comes from that
commit.
`make check-iceberg-vendor` compares the tree with the manifest. Do not edit
an imported file without recording it below and running
`python3 scripts/check_iceberg_vendor.py --write`.

## What is here

- The five crates RePark names in `[patch.crates-io]`: `iceberg`, `iceberg-datafusion`,
  `iceberg-catalog-glue`, `iceberg-catalog-s3tables` and `iceberg-storage-opendal`.
- `iceberg-sketches`, which `iceberg` depends on.
- `iceberg_test_utils`, a dev-dependency of four of those crates.
- The root manifest, `Cargo.lock`, `rust-toolchain.toml`, `LICENSE` and `NOTICE`.
- `docs/ENGINE_CONTRACT.md` and `docs/parity/`.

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
| `crates/integrations/datafusion/src/physical_plan/delete.rs`, `update.rs` and `row_lineage.rs` | Copy-on-write DELETE and UPDATE run over file groups. `cow_scan_stream` became `cow_scan`, which returns the scan | Both passes ran in one task. See [the measurements](../../docs/perf/iceberg-row-level-writes-2026-12-22.md) |
| `crates/integrations/datafusion/src/lib.rs`, `src/physical_plan/mod.rs` and `src/physical_plan/map.md` | The new module, its exports and the map rows | As above |
| `crates/iceberg/src/io/file_io.rs`, `io/mod.rs`, `src/table.rs` and `src/transaction/mod.rs` | `begin_write` on `FileIO` and `Table`. A commit reports to the write attempt when its request is sent and when it is refused | A failed or cancelled DELETE, UPDATE or MERGE left files behind |
| `crates/iceberg/src/io/storage/mod.rs` and `io/storage/local_fs.rs` | `Storage::delete_now`, for storage that deletes without waiting | A cancelled statement cannot wait |
| `crates/integrations/datafusion/tests/shared_puffin_dv/extra.rs` | Three tests that expected files to be left after a failure were replaced by three that expect none | As above |

Added files, written for RePark:

| File | Purpose |
|---|---|
| `crates/integrations/datafusion/src/physical_plan/file_groups.rs` | Reads and rewrites file groups as DataFusion partitions |
| `crates/integrations/datafusion/src/physical_plan/file_groups_tests.rs` | Its tests |
| `crates/iceberg/src/io/write_attempt.rs` | Records the files a statement opens and deletes them unless its commit was sent |
| `crates/iceberg/src/io/write_attempt_tests.rs` | Its tests |

Compare with the source:

```bash
git clone https://github.com/TRO-Wolf/iceberg-rust fork
git -C fork checkout bc7f07c8941d4c167ebf79232fe6c7ce0139a2b9
diff -rq fork vendor/iceberg-rust | grep -v '^Only in fork'
```

The output names the 21 modified files, the four added files, this file and the manifest.

## Building and testing

This is a workspace of its own. RePark excludes it and builds the crates as path
dependencies with RePark's lockfile, toolchain and profiles.

`Cargo.lock` is the source commit's file and still lists the packages of the crates left
out, so `--locked` fails until Cargo prunes it. Pruning keeps every version. Test a copy so
that the tree stays equal to the manifest:

```bash
copy=$(mktemp -d)
git archive HEAD vendor/iceberg-rust | tar -x -C "$copy"
cd "$copy/vendor/iceberg-rust"
export RUSTUP_TOOLCHAIN=1.96.0
cargo metadata --format-version 1 > /dev/null
cargo nextest run --locked --workspace --all-features \
  -E 'not (binary(file_io_s3_test) + binary(file_io_gcs_test) + binary(glue_catalog_test))'
cargo test --locked --workspace --all-features --doc
```

The three excluded test binaries need the Docker services of the source repository.
[The workflow](../../.github/workflows/iceberg-vendor.yml) runs the same commands. These
tests resolve the versions in this `Cargo.lock`, which are older than RePark's for some
packages, such as Arrow 58.4.0 against 58.4.2.
