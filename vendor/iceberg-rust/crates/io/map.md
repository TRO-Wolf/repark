# map.md — crates/io (`repark-iceberg-io`)

`FileIO` and its storage back ends. It depends on [the error crate](../error/map.md).

| Path | What it is |
|---|---|
| `src/file_io.rs` | `FileIO`, its builder, `InputFile`, `OutputFile`, `FileRead`, `FileWrite` |
| `src/storage/mod.rs` | The `Storage` and `StorageFactory` traits |
| `src/storage/{local_fs,memory}.rs` | The two back ends in this crate. OpenDAL is `crates/storage/opendal`. |
| `src/write_attempt.rs` | `WriteAttempt`: the files that one statement opened, deleted unless its commit was sent. A failed statement waits for its storage calls under way and refuses later ones |
| `src/write_attempt_tests.rs` | Its tests |
| `src/storage/config/` | Property names and parsing for S3, GCS, OSS and Azure |

- The dev-dependency `iceberg` is [doc_names](../doc_names/map.md), for the documentation examples.
- The manifest cache needs manifests: `crates/scan/src/object_cache.rs`.
- Layers: [split plan](../../docs/split-plan.md).
