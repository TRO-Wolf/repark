# Split plan: the layers of the `iceberg` crate

The vendored `iceberg` crate had 333,859 lines in `src/`. This plan moves its layers into
crates of their own. `iceberg` stays, and re-exports every path that is public today,
so nothing outside `vendor/iceberg-rust/` changes its source. No behaviour changes.

The work has two parts. [Part 1](#part-1-the-bottom-layers) moved the five bottom layers.
[Part 2](#part-2-the-upper-layers) moves the rest and leaves `iceberg` as a facade.

# Part 1: the bottom layers

## Crates and dependencies

| Crate | Directory | Contents | Rust files | Lines | Tests |
|---|---|---|---:|---:|---:|
| `repark-iceberg-error` | `crates/error` | `Error`, `ErrorKind`, `Result`, `ensure_data_valid!`, the `From` conversions | 2 | 636 | 6 |
| `repark-avro` | `crates/avro` | object-container headers and Avro names | 3 | 1,208 | 0 |
| `repark-iceberg-io` | `crates/io` | `FileIO` and `storage/` | 11 | 4,582 | 97 |
| `repark-iceberg-format` | `crates/format` | `spec/`, `transform/`, `puffin/`, `variant/`, `compression`, `metadata_columns`, `delete_vector`, the Avro and Arrow schema conversions, the predicate types and their JSON codec, table identifiers, updates and requirements | 109 | 80,331 | 1,332 |
| `repark-iceberg-expr` | `crates/expr` | `visitors/`: projections, evaluators, residuals, aggregates | 19 | 19,437 | 274 |
| `iceberg` | `crates/iceberg` | everything else, and the facade | 328 | 227,986 | 3,004 |

Lines and tests are those in `src/`, tests counted by attribute. The tests of `repark-avro` need
schemas and manifests, so they are in the crates above it.

```mermaid
flowchart BT
  err[repark-iceberg-error]
  avro[repark-avro] --> err
  io[repark-iceberg-io] --> err
  fmt[repark-iceberg-format] --> avro & io & err
  expr[repark-iceberg-expr] --> fmt & err
  ice[iceberg] --> expr & fmt & io & avro & err
```

## Where this differs from the design

The design lists the layers as error, Avro, format, expressions, I/O. Four facts in the code change
the order or the contents.

1. **I/O sits below format.** `TableMetadata::read_from`, `TableMetadata::write_to`,
   `Snapshot::load_manifest_list`, `ManifestFile::load_manifest`, `ViewMetadata::read_from` and
   `ManifestWriterBuilder` take a `FileIO` or an `OutputFile`. They are public inherent methods, and
   an inherent method must live in the crate of its type. Moving them up means a trait that every
   caller has to import. `FileIO` and the storage back ends need only the error type, so they go
   below. The manifest cache, `io/object_cache.rs`, needs `ManifestList`, `Manifest` and the scan
   fixtures. It stays in `iceberg` with `cache.rs`, for the scan or catalog layer.
2. **The predicate types are part of format.** `Transform::project` and
   `Transform::strict_project` are public inherent methods that take a `BoundPredicate` and return a
   `Predicate`. `Schema` stores a `StructAccessor` for each field. So `expr/{mod,term,predicate,accessor}.rs`
   go to format, with their JSON codec `expr/expression_parser.rs`. Java has the same shape:
   transforms and expressions are both in `iceberg-api`. `repark-iceberg-expr` gets everything that
   walks a predicate.
3. **The Avro schema conversion is part of format.** `avro/schema.rs` and `avro/schema_build.rs`
   convert `spec::Schema`, and the manifest code calls them. `repark-avro` gets what does not know
   Iceberg types.
4. **The Arrow schema conversion is part of format.** `arrow/schema.rs` holds
   `impl TryFrom<&ArrowSchema> for spec::Schema` and the reverse. With `Schema` in another crate
   both would break the orphan rule. The file needs only `spec`.

The base crate is only the error type. No lower layer needs `runtime`, so it stays in `iceberg`.
`utils::strip_trailing_slash` has one lower user, `MetadataLocation`, and moves beside it.

`error.rs` implements `From` for the errors of Arrow, Parquet, Avro, reqwest and others. The orphan
rule keeps those impls with `Error`, so the base crate depends on those libraries. They are
dependencies of `iceberg` already.

## Modules

| Module today | Goes to |
|---|---|
| `error.rs` | `crates/error/src/error.rs` |
| `avro/name.rs`, `avro/ocf.rs` | `crates/avro/src/` |
| `avro/schema.rs`, `avro/schema_build.rs`, `avro/f_avro_name_1_ocf_tests.rs` | `crates/format/src/avro/` |
| `io/file_io.rs`, `io/storage/**` | `crates/io/src/` |
| `spec/**` without `promotion_tests.rs`, `transform/**`, `puffin/**`, `variant/**`, `compression.rs`, `metadata_columns.rs`, `delete_vector.rs` | `crates/format/src/`, same names |
| `arrow/schema.rs` | `crates/format/src/arrow/schema.rs` |
| `expr/{mod,term,predicate,accessor,expression_parser,predicate_container_tests}.rs` | `crates/format/src/expr/` |
| `catalog/metadata_location.rs`, and from `catalog/mod.rs` the identifiers, creations, updates and requirements | `crates/format/src/catalog/` |
| `expr/visitors/**` | `crates/expr/src/visitors/` |
| `io/object_cache*.rs`, `cache.rs`, `runtime/`, `utils.rs`, `delete_vector_container*`, `delete_vector_lookup.rs`, `delete_file_index.rs`, `events/`, `metrics/`, `catalog/` (the trait, commits, memory catalog, locks, metadata cache), `table.rs`, `view.rs`, `scan/`, `arrow/` (readers), `writer/`, `transaction/`, `maintenance/`, `inspect/`, `test_utils.rs` | stay |

`delete_vector_container` was meant for format. It takes a `Table` and writes through
`DVFileWriter`, so it stays with the writers.

## References that point up, and how each is resolved

Measured with a parser over `crate::` paths, `use` groups expanded, one count for each imported name.
Against the graph above no production reference points up, once the items in this table have moved.

| From | To | Count | Resolution |
|---|---|---:|---|
| `spec` | `io` (`FileIO`, `OutputFile`, `RedactedProps`, `is_truthy`) | 10 | I/O is below format |
| `puffin` | `io` (`InputFile`, `OutputFile`, `FileRead`, `FileWrite`) | 5 | same |
| `delete_vector` | `io` | 1 | same |
| `spec` | `expr` (predicate types, `StructAccessor`) | 16 | the types are in format |
| `avro` | `spec` | 11 | the two schema files are in format |
| `spec` | `catalog` (`TableUpdate`, `TableCreation`, `ViewUpdate`, `ViewCreation`, `NamespaceIdent`, `MetadataLocation`) | 7 | the types move to format |
| `spec` | `delete_file_index` (`is_deletion_vector`, `referenced_data_file_location`) | 2 | both functions read one `DataFile`; they move into `spec` |
| `catalog/metadata_location.rs` | `utils::strip_trailing_slash` | 1 | the function moves into that file |
| `expr/visitors` | `arrow` (`get_parquet_stat_{min,max}_as_datum`) | 2 | `arrow/schema.rs` is in format |
| `io/object_cache.rs` | `spec`, `expr::accessor` | 21 | the file stays in `iceberg` |

Test code that points up stays above, and is taken out of the file it is in:

| Test | Needs | Goes to |
|---|---|---|
| `spec/promotion_tests.rs`, `avro/f_avro_name_1_tests.rs` | writers, transactions, memory catalog | `crates/iceberg/src/format_tests/` |
| three async tests in `catalog/metadata_location.rs` | transactions, memory catalog | same |
| two tests in `spec/table_metadata_builder.rs` | `Table` | same |
| `loader_tests` in `delete_vector.rs` | `DVFileWriter` | same |
| four tests in `expr/predicate.rs`, one in `expr/predicate_container_tests.rs` | visitors | `crates/expr/src/visitors/predicate_walk_tests.rs` |

## Inherent and foreign impls that would leave the crate of their type

A scan of every `impl` header against the crate of its type finds four.

| Impl | File | Resolution |
|---|---|---|
| `impl TableMetadata { read_from_measured }` | `catalog/table_metadata_cache.rs` | moves into `spec` |
| `impl ViewRepresentations { new }` | `catalog/mod.rs` | moves with `ViewCreation` |
| `impl From<CatalogSnapshot> for Snapshot` | `catalog/mod.rs` | `CatalogSnapshot` is private to the `TableUpdate` codec and moves with it |
| `impl TryFrom<&ArrowSchema> for Schema` and the reverse | `arrow/schema.rs` | the file moves |

## Facade

`crates/iceberg/src/lib.rs` replaces `pub mod spec;` with a `pub use` of the module from
`repark-iceberg-format`, and so on for the others. `iceberg::io`, `iceberg::expr` and
`iceberg::arrow` keep a file of their own, because part of each stays or comes from two crates. Files
that stay in `iceberg` keep their `crate::spec::…` paths, which resolve through the facade.

## Tests, documentation tests and fixtures

- `testdata/` stays in `crates/iceberg`, because its integration tests read most of it. The format
  crate gets a symbolic link to it.
- The documentation examples say `use iceberg::spec::…` and `use iceberg::io::…`. They keep that text,
  so the format and I/O crates need something named `iceberg` in their tests. `crates/doc_names`
  re-exports the two crates under those paths, and both have it as a dev-dependency renamed to
  `iceberg`. A dev-dependency on the real `iceberg` crate would point up the graph and would build
  everything to test the smallest crate. A dev-dependency of the format crate on itself does not
  work, because Cargo ignores its new name.
- Some helpers were compiled only under `cfg(test)` and are used by tests that are now in a crate
  above: `Snapshot::parent_snapshot`, `new_unchecked` of three predicate types, the parse counter in
  `ocf.rs`, the predicate and deletion-vector fixtures, and the sort in `to_i64_entry` that makes
  written manifests repeatable in tests. Their gate became `any(test, feature = "test-support")`, in
  ten places. Only dev-dependencies turn that feature on. RePark never does.
- Every test function of the source is still there, by name and by count.

## Visibility

`pub(crate)` ends at the crate, so what a crate above uses became `pub`. The table lists all 195
items in moved files. `is_truthy`, now in `crates/io/src/lib.rs`, is one more. The compiler named each one: an item was widened only when a check of the crate above, or of
its tests, failed without it. The new crates do not set `deny(missing_docs)`, because a widened item
may have no documentation and this package adds no comments.

Widened items can be reached through `iceberg` as well, for example `iceberg::spec::MetricsByFieldId`
or the fields of `TableMetadata`. They are not part of its supported interface.

| File | Items now public |
|---|---|
| `crates/error/src/error.rs` | fn: `timestamp_ms_to_utc` |
| `crates/avro/src/name.rs` | fn: `java_avro_name`, `sanitize_avro_value_names`, `uniquified_avro_names`, `strictify_avro_field_names`, `avro_field_name`, `set_record_name`, `iceberg_field_name` |
| `crates/avro/src/ocf.rs` | fn: `ocf_json_parse_count`, `repair_avro_container`, `repaired_ocf_parts`, `ocf_repaired_stream` |
| `crates/format/src/spec/datatypes.rs` | fn: `NestedField::with_id` |
| `crates/format/src/spec/manifest_list.rs` | fn: `ManifestFile::load_manifest_parts_with_schema_fallback` |
| `crates/format/src/spec/metrics_config.rs` | struct: `MetricsByFieldId`; field: `MetricsByFieldId::stats_eligible`; fn: `MetricsByFieldId::new`, `MetricsByFieldId::mode_for` |
| `crates/format/src/spec/mod.rs` | use: `values::decimal_utils` |
| `crates/format/src/spec/partition.rs` | fn: `PartitionSpec::from_fields_unchecked`; field: `UnboundPartitionSpec::spec_id`, `UnboundPartitionSpec::fields` |
| `crates/format/src/spec/promotion.rs` | fn: `DataFile::promoted_lower_bound`, `DataFile::promoted_upper_bound`, `Struct::promoted_to`, `TableMetadata::current_partition_key`, `ManifestEntry::with_promoted_partition` |
| `crates/format/src/spec/snapshot.rs` | field: `Snapshot::manifest_list`, `Snapshot::summary`; fn: `Snapshot::parent_snapshot` |
| `crates/format/src/spec/snapshot_summary.rs` | fn: `update_snapshot_summaries` |
| `crates/format/src/spec/table_metadata.rs` | static: `INITIAL_SEQUENCE_NUMBER`; field: `TableMetadata::format_version`, `TableMetadata::table_uuid`, `TableMetadata::location`, `TableMetadata::last_sequence_number`, `TableMetadata::last_updated_ms`, `TableMetadata::last_column_id`, `TableMetadata::schemas`, `TableMetadata::current_schema_id`, `TableMetadata::partition_specs`, `TableMetadata::default_spec`, `TableMetadata::default_partition_type`, `TableMetadata::last_partition_id`, `TableMetadata::properties`, `TableMetadata::current_snapshot_id`, `TableMetadata::snapshots`, `TableMetadata::snapshot_log`, `TableMetadata::metadata_log`, `TableMetadata::sort_orders`, `TableMetadata::default_sort_order_id`, `TableMetadata::refs`, `TableMetadata::statistics`, `TableMetadata::partition_statistics`, `TableMetadata::encryption_keys`, `TableMetadata::next_row_id` |
| `crates/format/src/spec/table_metadata_commit.rs` | fn: `TableMetadata::branch_retention` |
| `crates/format/src/spec/table_metadata_measured.rs` | fn: `TableMetadata::read_from_measured` |
| `crates/format/src/spec/table_properties.rs` | fn: `TableProperties::persisted_properties` |
| `crates/format/src/spec/view_version.rs` | field: `ViewRepresentations::0` |
| `crates/format/src/spec/manifest/data_file.rs` | field: `DataFile::content`, `DataFile::file_path`, `DataFile::file_format`, `DataFile::partition`, `DataFile::record_count`, `DataFile::file_size_in_bytes`, `DataFile::column_sizes`, `DataFile::value_counts`, `DataFile::null_value_counts`, `DataFile::nan_value_counts`, `DataFile::lower_bounds`, `DataFile::upper_bounds`, `DataFile::key_metadata`, `DataFile::split_offsets`, `DataFile::equality_ids`, `DataFile::sort_order_id`, `DataFile::first_row_id`, `DataFile::partition_spec_id`, `DataFile::referenced_data_file`, `DataFile::content_offset`, `DataFile::content_size_in_bytes` |
| `crates/format/src/spec/manifest/entry.rs` | fn: `apply_manifest_list_context` |
| `crates/format/src/spec/manifest/mod.rs` | fn: `Manifest::try_from_avro_bytes` |
| `crates/format/src/spec/manifest/writer.rs` | fn: `ManifestWriter::add_entry`, `ManifestWriter::add_delete_entry`, `ManifestWriter::add_existing_entry` |
| `crates/format/src/spec/name_mapping/create.rs` | fn: `nested_mapping` |
| `crates/format/src/spec/name_mapping/mod.rs` | use: `create::nested_mapping` |
| `crates/format/src/spec/schema/cache_charge.rs` | fn: `Schema::alias_entries`, `Schema::name_index_entries`, `Schema::lowercase_name_index_entries`, `Schema::hidden_index_capacities`, `Schema::accessor_entries`, `Schema::identifier_storage_capacity` |
| `crates/format/src/spec/schema/mod.rs` | fn: `Schema::is_same_schema` |
| `crates/format/src/spec/schema/visitor.rs` | fn: `visit_type_with_partner` |
| `crates/format/src/spec/values/datum.rs` | fn: `Datum::new` |
| `crates/format/src/spec/values/literal.rs` | fn: `Literal::timestamp_nano`, `Literal::timestamptz_nano` |
| `crates/format/src/spec/values/map.rs` | fn: `Map::pairs`, `Map::storage_capacities` |
| `crates/format/src/spec/values/mod.rs` | use: `_serde::RawLiteral`; mod: `decimal_utils` |
| `crates/format/src/spec/values/primitive.rs` | fn: `PrimitiveLiteral::promote_to` |
| `crates/format/src/puffin/metadata.rs` | fn: `FileMetadata::read` |
| `crates/format/src/metadata_columns.rs` | fn: `schema_with_partition` |
| `crates/format/src/delete_vector.rs` | struct: `DeleteVectorCoordinates`; field: `DeleteVectorCoordinates::referenced_data_file`, `DeleteVectorCoordinates::content_offset`, `DeleteVectorCoordinates::content_size_in_bytes`; fn: `validate_delete_vector_coordinates`, `encode_deletion_vector_v1`; mod: `fixtures` |
| `crates/format/src/arrow/schema.rs` | fn: `variant_path_within`, `visit_schema`, `get_field_id_from_metadata`, `get_arrow_datum`, `get_parquet_stat_min_as_datum`, `get_parquet_stat_max_as_datum` |
| `crates/format/src/avro/schema.rs` | fn: `schema_to_avro_schema`, `avro_schema_to_schema` |
| `crates/format/src/catalog/metadata_location.rs` | field: `MetadataLocation::version`; fn: `write_metadata_dir`, `strip_trailing_slash`, `MetadataLocation::for_hadoop_metadata`, `MetadataLocation::rebased`, `MetadataLocation::hadoop_version_hint`, `MetadataLocation::hadoop_version`, `MetadataLocation::hadoop_version_siblings`, `MetadataLocation::from_file_path` |
| `crates/format/src/expr/accessor.rs` | fn: `StructAccessor::new`, `StructAccessor::position`, `StructAccessor::r#type`, `StructAccessor::is_nested`, `StructAccessor::inner`, `StructAccessor::is_present`, `StructAccessor::get` |
| `crates/format/src/expr/mod.rs` | mod: `accessor`, `predicate_fixtures` |
| `crates/format/src/expr/predicate.rs` | const: `MAX_PREDICATE_DEPTH`; fn: `LogicalExpression::new`, `UnaryExpression::new_unchecked`, `BinaryExpression::new_unchecked`, `SetExpression::new_unchecked`, `BoundPredicate::and`, `BoundPredicate::or`, `BoundPredicate::negate` |
| `crates/format/src/expr/predicate_fixtures.rs` | fn: `table_schema_simple`, `nested_logical_predicate`, `with_stack_for_depth`, `left_folded_conjunction`, `rewrite_corpus`, `table_schema_with_containers` |
| `crates/expr/src/visitors/bound_predicate_visitor.rs` | fn: `visit` |
| `crates/expr/src/visitors/expression_evaluator.rs` | struct: `ExpressionEvaluator`; fn: `ExpressionEvaluator::new`, `ExpressionEvaluator::eval` |
| `crates/expr/src/visitors/inclusive_metrics_evaluator.rs` | struct: `InclusiveMetricsEvaluator`; fn: `InclusiveMetricsEvaluator::eval` |
| `crates/expr/src/visitors/inclusive_projection.rs` | struct: `InclusiveProjection`; fn: `InclusiveProjection::new`, `InclusiveProjection::project` |
| `crates/expr/src/visitors/manifest_evaluator.rs` | struct: `ManifestEvaluatorBuilder`, `ManifestEvaluator`; fn: `ManifestEvaluatorBuilder::build`, `ManifestEvaluator::builder`, `ManifestEvaluator::eval` |
| `crates/expr/src/visitors/mod.rs` | mod: `bound_predicate_visitor`, `expression_evaluator`, `inclusive_metrics_evaluator`, `inclusive_projection`, `manifest_evaluator`, `page_index_evaluator`, `residual_evaluator`, `row_group_metrics_evaluator`, `strict_metrics_evaluator`, `strict_projection` |
| `crates/expr/src/visitors/page_index_evaluator.rs` | enum: `PageNullCount`; struct: `PageIndexEvaluator`; fn: `PageIndexEvaluator::eval`, `PageIndexEvaluator::eq_keeps_page`, `PageIndexEvaluator::in_keeps_page`, `predicate_can_prune_pages` |
| `crates/expr/src/visitors/residual_evaluator.rs` | struct: `ResidualEvaluator`; fn: `ResidualEvaluator::unpartitioned`, `ResidualEvaluator::of`, `ResidualEvaluator::residual_for`, `ResidualEvaluator::residual_bound_for` |
| `crates/expr/src/visitors/row_group_metrics_evaluator.rs` | struct: `RowGroupMetricsEvaluator`; fn: `RowGroupMetricsEvaluator::eval` |
| `crates/expr/src/visitors/strict_metrics_evaluator.rs` | struct: `StrictMetricsEvaluator`; fn: `StrictMetricsEvaluator::eval` |
| `crates/expr/src/visitors/strict_projection.rs` | struct: `StrictProjection`; fn: `StrictProjection::new`, `StrictProjection::strict_project` |

`python3 split/split_crates.py widened` prints this table.

## What was done in which order

1. Refactors inside `iceberg`, one commit each: catalog value types into files of their own, the two
   delete-file functions, `strip_trailing_slash` and `read_from_measured`, the tests that need an
   upper layer, the predicate tests that need a visitor, the deletion-vector fixture.
2. One commit for each crate, from the bottom: error, Avro, I/O, format, expressions. Files moved
   with `git mv`, and `split/split_crates.py` rewrote their paths.

`python3 split/split_crates.py check` compares every moved file with the file it was before its move.
Comments, literals, imports and code must be equal once crate paths, visibility, the test gate and
line wrapping are set aside. It also counts the changed lines of each kind. The files `lib.rs` and
the `mod.rs` files of `arrow`, `avro` and `catalog` in the new crates are not moves. They hold only
module declarations and re-exports, and `is_truthy` in the I/O crate.

`python3 split/split_crates.py balance 4e40836bd` covers the refactors as well. It counts every
comment, literal and piece of code in all vendored Rust files before the split and at `HEAD`, and
prints what is not on both sides. Of about 284,000 pieces of code the differences are the renamed
fixture path in one test, test module headers and the place of one crate attribute. The new comments
are the licence headers of 13 files that hold moved code, and one module line that is now in two files.

## What can be seen from outside

- **Log targets.** Five `tracing::warn!` calls moved. Their target is the module path, so it is now
  `repark_iceberg_format::spec::…` or `repark_iceberg_io::storage::…` in place of `iceberg::…`. A
  filter that names `iceberg` alone no longer selects them. RePark sets no such filter. A user who
  sets `RUST_LOG=iceberg=…` has to add the two new names.
- **Names in backtraces** change in the same way.

## Rows outside this tree that followed a move

Three rows in RePark's gates name a moved file by its exact path. They have the new path and nothing
else changed in them.

| File | Row |
|---|---|
| `.typos.toml` | `spec/schema/mod.rs` |
| `scripts/docs_links_allowlist.txt` | `spec/manifest/map.md`, `variant/map.md` |

## Left for later

- `iceberg` still declares twelve dependencies that its own code no longer uses: `array-init`,
  `base64`, `derive_builder`, `fastnum`, `once_cell`, `ordered-float`, `reqwest`, `serde_bytes`,
  `serde_derive`, `serde_repr`, `serde_with` and `url`. Removing them edits the `iceberg` entry of
  RePark's lockfile, which this package keeps to additions.
- `io/object_cache.rs` and `cache.rs` belong to the scan or catalog layer.
- The documents under `docs/parity/` and some comments name the old file paths. `split/moves.tsv` maps
  each old path to the new one.

# Part 2: the upper layers

## Crates

| Crate | Directory | Contents | Lines today |
|---|---|---|---:|
| `repark-iceberg-read` | `crates/read` | `arrow/` without its four writer helpers, the scan task types, the footer cache with its `CacheScope`, `runtime/`, `available_parallelism` | 44,700 |
| `repark-iceberg-scan` | `crates/scan` | `table.rs`, `scan/`, `inspect/`, `delete_file_index.rs`, the manifest cache, `cache.rs`, `events/`, `metrics/`, `test_utils.rs` | 36,200 |
| `repark-iceberg-write` | `crates/write` | `writer/` and from `arrow/` the partition splitter, the partition value calculator, the batch projector and the NaN counter | 25,900 |
| `repark-iceberg-catalog` | `crates/catalog/base` | the `Catalog` trait, `TableCommit`, the memory catalog, locks, the metadata cache, `view.rs` | 11,600 |
| `repark-iceberg-txn` | `crates/txn` | `transaction/`, `delete_vector_container/`, `delete_vector_lookup.rs` | 61,300 |
| `repark-iceberg-maintenance` | `crates/maintenance` | `maintenance/` | 48,100 |
| `iceberg` | `crates/iceberg` | re-exports, integration tests and fixtures | 100 |

`crates/catalog/` already holds the Glue and S3 Tables catalogs, so the trait goes beside them.

```mermaid
flowchart BT
  low[error, avro, io, format, expr]
  read[repark-iceberg-read] --> low
  scan[repark-iceberg-scan] --> read
  write[repark-iceberg-write] --> read
  cat[repark-iceberg-catalog] --> scan
  txn[repark-iceberg-txn] --> cat & write
  maint[repark-iceberg-maintenance] --> txn
  ice[iceberg] --> maint
```

An arrow stands for the direct dependency on the layer below. A crate may also use every crate
under it. `write` and `scan` do not know each other.

## Where `Table` lives

`Table` lives in `repark-iceberg-scan`. Its public inherent methods and its fields decide that:

| Member of `Table` | Type it names | Where that type is |
|---|---|---|
| `scan`, `batch_scan`, `incremental_append_scan`, `incremental_changelog_scan` | builders that hold a `&Table` | scan |
| `inspect` | `MetadataTable`, which holds a `&Table` | scan |
| `can_delete_using_metadata` | plans a scan in its body | scan |
| `reader_builder` | `ArrowReaderBuilder` | read |
| `footer_cache`, a field and a method | `TableFooterCache` | read |
| `object_cache`, a field and a method | `ObjectCache` for manifests | scan |

An inherent method must be in the crate of its type, and `table.scan()` must work without a new
import. So `Table`, the scan builders and the metadata tables are one crate, and the reader is
below it. No method of `Table` names a writer, a catalog or a transaction. `Transaction::new` takes
the table, not the other way round. The `Catalog` trait returns `Table`, so it is above.

## Where this differs from the design

1. **`read` is below `scan`.** `Table::reader_builder` and `TableScan::to_arrow` use the reader, and
   the reader never plans. It takes `FileScanTask` values, so the task types go down with it.
   The planner and the reader still have a crate each.
2. **`Table` is in `scan`**, not in `catalog` or `txn`. The section above gives the reason.
3. **`events/` and `metrics/` are in `scan`**, the lowest crate that reports them. `txn` uses them too.
4. **The deletion-vector container is in `txn`, not in `write`.** It takes a `Table`, reads the
   manifests of its snapshot and prepares the files of one commit. In `write` it would make the
   writers depend on scan planning. Its tests commit transactions. `delete_vector_lookup.rs` goes
   with it.
5. **Views are in `catalog`.** `Catalog::update_view` takes a `ViewCommit` and returns a `View`.
6. **`write` depends on `read`.** The writers use the conversions between Arrow and Iceberg values,
   and the Parquet writer reads footers through `ArrowFileReader`. The four files under `arrow/`
   that no reader uses go to `write`.

## References that point up

Production code, measured as before. No other reference points up.

| From | To | Resolution |
|---|---|---|
| `arrow` (5 files) | `scan::ArrowRecordBatchStream` | the alias moves beside the other stream aliases in `scan/task.rs` |
| `arrow` (10 files) | the types in `scan/task.rs` | the file goes to `read` |
| `arrow/partition_constant.rs` | `inspect/partition_values.rs` | the file goes to `read` |
| `arrow/footer_cache.rs` | `catalog::CacheScope` | the type gets a file of its own and goes to `read` |
| `arrow/delete_file_loader.rs` | `pos_delete_schema` in the position-delete writer | the function reads two reserved columns. It goes to `format` |
| `writer/mod.rs` | `Table`, in `resolve_output_spec` | the function reads the metadata of one table. It goes to `scan` |

The two functions keep their public paths under `iceberg::writer` through re-exports.

A scan of every `impl` header finds no inherent and no foreign impl that would leave the crate of
its type.

## Tests that point up

A test that needs a layer above its own goes to the lowest crate that has everything it uses. No
crate gets a dev-dependency on a layer above it for its unit tests, because the crate would then be
compiled twice and its types would not match.

| Tests | Need | Go to |
|---|---|---|
| `arrow/changelog_reader_tests.rs`, `arrow/f_transform_arrow_types_1_tests.rs` | transactions, memory catalog | `txn/src/read_tests/` |
| `arrow/page_prune_tests.rs`, `arrow/page_prune_perf_tests.rs`, the Avro and ORC cases in `arrow/delete_file_loader.rs` | writers | `write/src/read_tests/` |
| `arrow/footer_cache_tests.rs` | `Table`, memory catalog | `catalog/base/src/read_tests/` |
| `arrow/spark_fixture_tests.rs` | `Table` | `scan/src/read_tests/` |
| `scan/evo_scan_tests.rs`, `scan/incremental/window_tests.rs`, most tests in `scan/incremental.rs`, `inspect/binary_partition_tests.rs`, `inspect/promoted_partition_tests.rs` | transactions, memory catalog | `txn/src/scan_tests/` |
| `writer/base_writer/position_delete_writer_spec_stamp.rs` | transactions, memory catalog | `txn/src/write_tests/` |
| the `hadoop_*` tests of the memory catalog, three tests in `catalog/memory/catalog.rs` | transactions | `txn/src/catalog_tests/` |
| `iceberg/src/format_tests/` | writers, transactions, memory catalog | `txn/src/format_tests/` |

Helpers that tests of a crate above use get the gate `any(test, feature = "test-support")`: the
memory catalog helpers, the mock of `Catalog`, and the page-pruning fixture. Each new crate has that
feature only if it needs it.

## Items that must become public

Named items that production code of a crate above uses today through `pub(crate)`. Methods and fields
follow from the compiler. The final list is generated by `split_crates.py widened`.

| Now in | Items | Needed by |
|---|---|---|
| `arrow/` | `BasicDeleteFileLoader`, `CachingDeleteFileLoader`, `ParquetReadOptions`, `evaluate_predicate_to_mask`, `create_primitive_array_repeated`, `create_primitive_array_single_element`, `array_with_parent_validity`, `unified_partition_type` | scan, write, txn, maintenance |
| `scan/task.rs` | `DeleteFileContext`, `merge_tasks` | scan, maintenance |
| `scan/` | `PROPERTY_SPLIT_LOOKBACK_DEFAULT`, `PackingIterator`, `parse_name_mapping` | maintenance |
| `inspect/partition_values.rs` | `append_partition`, `compare_partition_values` | scan |
| `runtime/`, `utils.rs` | `spawn`, `spawn_blocking`, `available_parallelism` | scan |
| `table.rs` | `Table::with_metadata`, `Table::with_metadata_location` | catalog |

Items that part 1 made public stay so where a crate above still reads them. An item that no crate
above uses any more becomes private again.

## Documentation examples

The examples say `use iceberg::…`. `repark-iceberg-doc-names` stays for the crates whose examples
need few names, and gets a feature for `scan`. The examples of `writer/` and `maintenance/` use
catalogs, transactions and writers together. `iceberg` is now only re-exports, so these two crates
have it as a dev-dependency.

## Order

1. Refactors inside `iceberg`, one small commit each, so that the moves touch only paths and
   visibility: the types and functions in the tables above, the fixtures, the tests.
2. One commit for each crate, from the bottom: read, scan, write, catalog, txn, maintenance.
3. The facade, the unused dependencies, and what can be private again.
