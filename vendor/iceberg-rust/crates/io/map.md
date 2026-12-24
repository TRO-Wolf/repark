# map.md — crates/io (`repark-iceberg-io`)

`FileIO` and its storage back ends. It depends on [the error crate](../error/map.md).

| Path | What it is |
|---|---|
| `src/file_io.rs` | `FileIO`, its builder, `InputFile`, `OutputFile`, `FileRead`, `FileWrite` |
| `src/storage/mod.rs` | The `Storage` and `StorageFactory` traits |
| `src/storage/{local_fs,memory}.rs` | The two back ends in this crate. S3 is `crates/storage/object_store`. |
| `src/write_attempt.rs` | `WriteAttempt`: the files that one statement opened, deleted unless its commit was sent |
| `src/write_attempt_tests.rs` | Its tests |
| `src/storage/config/` | Property names and parsing for S3, GCS, OSS and Azure |
| `src/counting_storage.rs` | `CountingStorageFactory` and `CountingStorage`. They wrap any storage and count each call's requests and bytes per operation and file class. Opening a reader is free; each `read(range)` counts one request of the returned length. A writer counts bytes per chunk and one request at close. |
| `src/io_stats.rs` | The I/O counters: `IcebergIoOp`, `IcebergFileClass`, `IcebergIoCounters` (one 64-byte cell per operation and class) and the `IcebergIoStats` snapshot. `classify_iceberg_path` reads the path only. `*.metadata.json[.gz]` is table metadata. An Avro file under `metadata/` is a manifest list when named `snap-`, else a manifest. Parquet, ORC or Avro elsewhere is a data file, or a delete file when named `pos-del`, `eq-del`, `dv-` or `-deletes`. A Puffin file is a delete file outside `metadata/` or when named as a delete. Anything else is other. `ranged_read_op` counts a read on a data or delete file as a footer read when its bytes end with the Parquet `PAR1` or Puffin `PFA1` magic. |
| `src/io_stats_tests.rs` | Tests of the counters, the classifier and the footer rule. |
| `src/files.rs` | `write_text_file`: writes one small text object through a `FileIO`. |
| `src/hadoop_versions.rs` | The Hadoop layout: metadata file names, the `version-hint.text` read as Java reads it, and the newest listed version. |
| `src/location.rs` | Namespace location keys (`location`, then `location_uri`), `file_io_from`, and `classify_location_backend`. It accepts `file://`, a bare absolute path, `s3://` and `s3a://`. An unknown scheme, a mistyped `s3:/`, a relative path and an empty path fail loud. The factories that select S3 are in `crates/storage/object_store/src/scheme_factory.rs`. |
| `src/location_tests.rs` | Tests of the location rules. |
| `src/no_overwrite_storage.rs` | `NoOverwriteStorageFactory` and `NoOverwriteStorage`. `write` and `writer` refuse an existing path, as an S3 table bucket does; `write_new` delegates. Test-only: a repark-spark test builds it. |
| `src/no_overwrite_storage_tests.rs` | Tests of that wrapper. |
| `src/path_escape.rs` | `path_escape_kind`: says whether a warehouse path segment is a traversal (`.`, `..`, or containing `..`) or contains `/` or `\`. |

- The dev-dependency `iceberg` is [doc_names](../doc_names/map.md), for the documentation examples.
- The manifest cache needs manifests: `crates/scan/src/object_cache.rs`.
- Layers: [split plan](../../docs/split-plan.md).
