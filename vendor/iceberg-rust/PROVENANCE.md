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

- The five crates RePark names in `[patch.crates-io]`: `iceberg`, `iceberg-datafusion`,
  `iceberg-catalog-glue`, `iceberg-catalog-s3tables` and `iceberg-storage-opendal`.
- `iceberg-sketches`, which `iceberg` depends on.
- `iceberg_test_utils`, a dev-dependency of four of those crates.
- Five crates split out of `iceberg` here: `repark-iceberg-error`, `repark-avro`,
  `repark-iceberg-io`, `repark-iceberg-format` and `repark-iceberg-expr`. A sixth,
  `repark-iceberg-doc-names`, only serves their documentation tests.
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

RePark builds this crate with the features `opendal-s3`, `opendal-fs` and `opendal-memory`.
The same error-text and path rules reach Google Cloud Storage and OSS, which are also off.

## Split into crates

On 2026-12-22 the lowest layers of the `iceberg` crate moved into five crates. The
[split plan](docs/split-plan.md) gives the layers, the reasons and every item that became public.
Behaviour did not change. Byte identity with the source ended for the files named here.

| Commit | What changed |
|---|---|
| `e41eb97a4`, `4f09d20a2`, `db241edad`, `fc9837248`, `bd8319aeb`, `7a6358994` | Refactors inside `iceberg`. Items and tests moved between files, so that the later moves touch only paths and visibility |
| `935ca0cb0` | `split/split_crates.py` and `split/moves.tsv`, which lists the 141 moved files |
| `b75d860a5`, `1bd3b99bd`, `ffc233e54`, `463ad7e7e`, `52aa07140` | One crate each: error, Avro, I/O, format, expressions. The maps of `variant` and `spec/manifest` followed later |

- `split/split_crates.py move` ran `git mv` and rewrote the crate paths. The files were then formatted
  with the `rustfmt` and the settings of the source repository.
- `split/split_crates.py check` compares each moved file with the file before its move. It fails if
  a comment, a literal, an import or a line of code differs beyond crate paths, visibility, the test
  gate and line wrapping. It needs the commits above in the history.
- `split/split_crates.py balance 4e40836bd` counts all comments, literals and code in the vendored Rust
  files before the split and now, so it covers the refactors too.
- `crates/iceberg` keeps a facade: every public path of the source still resolves.
- Files that stayed in `crates/iceberg` changed only where they name a moved module: `lib.rs`, the
  `mod.rs` files of `arrow`, `avro`, `catalog`, `expr` and `io`, `utils.rs`, `delete_file_index.rs`,
  `catalog/table_metadata_cache.rs`, one test in `arrow/caching_delete_file_loader.rs`, two maps and
  `Cargo.toml`.

## Building and testing

This is a workspace of its own. RePark excludes it and builds the crates as path
dependencies with RePark's lockfile, toolchain and profiles.

`Cargo.lock` is the source commit's file. It still lists the packages of the crates left
out and does not list the new crates, so `--locked` fails until Cargo updates it. The
update keeps every version. Test a copy so that the tree stays equal to the manifest:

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
