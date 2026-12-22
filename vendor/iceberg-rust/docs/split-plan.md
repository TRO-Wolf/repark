# Split plan: the bottom layers of the `iceberg` crate

The vendored `iceberg` crate is one crate of 333,859 lines in `src/`. This plan moves its lowest
layers into crates of their own. `iceberg` stays, and re-exports every path that is public today,
so nothing outside `vendor/iceberg-rust/` changes its source. No behaviour changes.

## Crates and dependencies

| Crate | Directory | Contents | Files | Lines |
|---|---|---|---:|---:|
| `repark-iceberg-error` | `crates/error` | `error.rs`: `Error`, `ErrorKind`, `Result`, `ensure_data_valid!`, the `From` conversions | 1 | 633 |
| `repark-avro` | `crates/avro` | `avro/ocf.rs` (object-container headers) and `avro/name.rs` (Avro names) | 2 | 1,206 |
| `repark-iceberg-io` | `crates/io` | `io/file_io.rs` and `io/storage/` | 11 | 4,620 |
| `repark-iceberg-format` | `crates/format` | `spec/`, `transform/`, `puffin/`, `variant/`, `compression.rs`, `metadata_columns.rs`, `delete_vector.rs`, the Avro and Arrow schema conversions, the predicate types and their JSON codec, table identifiers, updates and requirements | about 105 | about 82,000 |
| `repark-iceberg-expr` | `crates/expr` | `expr/visitors/`: projections, evaluators, residuals, aggregates | 17 | 19,165 |
| `iceberg` | `crates/iceberg` | everything else, and the facade | about 320 | about 226,000 |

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
| four tests in `expr/predicate.rs`, one in `expr/predicate_container_tests.rs` | visitors | `crates/expr/src/visitors/` |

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
- The documentation examples say `use iceberg::spec::…`. They keep that text. The format crate has a
  dev-dependency on itself under the name `iceberg`, so the examples compile against the crate they
  document. It is not an edge to the `iceberg` package.
- Some helpers are compiled only under `cfg(test)` and are used by tests that are now in a crate
  above: `Snapshot::parent_snapshot`, `new_unchecked` of three predicate types, the parse counter in
  `ocf.rs`, the predicate fixtures, and the sort in `to_i64_entry` that makes written manifests
  repeatable in tests. Their gate becomes `any(test, feature = "test-support")`. Only
  dev-dependencies turn that feature on. RePark never does.

## Visibility

`pub(crate)` ends at the crate, so what a crate above uses becomes `pub`. The table lists the
candidates, found by name. The compiler decides which are really needed, and this table is then
replaced by the final list. The new crates do not set `deny(missing_docs)`, because a widened item
may have no documentation and this package adds no comments.

Widened methods and fields can be reached through `iceberg` as well. They are not part of its
supported interface.

| File | Items |
|---|---|
| `compression.rs` | fn: `decompress`, `is_none` |
| `delete_vector.rs` | field: `referenced_data_file`, `content_offset`, `content_size_in_bytes`; fn: `validate_delete_vector_coordinates`, `encode_deletion_vector_v1` |
| `error.rs` | fn: `timestamp_ms_to_utc` |
| `metadata_columns.rs` | fn: `schema_with_partition` |
| `transform/mod.rs` | fn: `new` |
| `catalog/metadata_location.rs` | fn: `write_metadata_dir`, `for_hadoop_metadata`, `rebased`, `hadoop_version_hint`, `hadoop_version`, `hadoop_version_siblings`, `from_file_path` |
| `avro/mod.rs` | mod: `name`, `ocf`; use: `schema` |
| `avro/name.rs` | fn: `java_avro_name`, `sanitize_avro_value_names`, `uniquified_avro_names`, `strictify_avro_field_names`, `avro_field_name`, `set_record_name`, `iceberg_field_name` |
| `avro/ocf.rs` | fn: `ocf_json_parse_count`, `repair_avro_container`, `repaired_ocf_parts`, `ocf_repaired_stream`; field: `bytes`, `complete` |
| `avro/schema.rs` | fn: `schema_to_avro_schema`, `visit`, `avro_schema_to_schema` |
| `spec/datatypes.rs` | fn: `with_id` |
| `spec/encrypted_key.rs` | field: `key_id`, `encrypted_key_metadata`, `encrypted_by_id`, `properties` |
| `spec/manifest_list.rs` | fn: `load_manifest_parts_with_schema_fallback` |
| `spec/metrics_config.rs` | struct: `MetricsByFieldId`; field: `stats_eligible`; fn: `new`, `mode_for` |
| `spec/mod.rs` | use: `table_metadata_builder`, `values` |
| `spec/partition.rs` | fn: `from_fields_unchecked`; field: `spec_id`, `fields` |
| `spec/promotion.rs` | fn: `promoted_to`, `promoted_lower_bound`, `promoted_upper_bound`, `current_partition_key`, `with_promoted_partition` |
| `spec/snapshot.rs` | field: `snapshot_id`, `parent_snapshot_id`, `sequence_number`, `timestamp_ms`, `manifest_list`, `summary`, `schema_id`, `encryption_key_id`, `row_range`; fn: `parent_snapshot`, `log` |
| `spec/snapshot_summary.rs` | fn: `update_snapshot_summaries` |
| `spec/table_metadata.rs` | field: `INITIAL_SEQUENCE_NUMBER`, `format_version`, `table_uuid`, `location`, `last_sequence_number`, `last_updated_ms`, `last_column_id`, `schemas`, `current_schema_id`, `partition_specs`, `default_spec`, `default_partition_type`, `last_partition_id`, `properties`, `current_snapshot_id`, `snapshots`, `snapshot_log`, `metadata_log`, `sort_orders`, `default_sort_order_id`, `refs`, `statistics`, `partition_statistics`, `encryption_keys`, `next_row_id` |
| `spec/table_metadata_commit.rs` | fn: `branch_retention` |
| `spec/table_properties.rs` | fn: `persisted_properties` |
| `spec/view_metadata.rs` | field: `format_version`, `location`, `current_version_id`, `versions`, `schemas`, `properties`; fn: `validate` |
| `spec/view_version.rs` | fn: `log`; field: `Vec` |
| `spec/name_mapping/create.rs` | fn: `nested_mapping` |
| `spec/name_mapping/mod.rs` | use: `create` |
| `spec/manifest/data_file.rs` | field: `content`, `file_path`, `file_format`, `partition`, `record_count`, `file_size_in_bytes`, `column_sizes`, `value_counts`, `null_value_counts`, `nan_value_counts`, `lower_bounds`, `upper_bounds`, `key_metadata`, `split_offsets`, `equality_ids`, `sort_order_id`, `first_row_id`, `partition_spec_id`, `referenced_data_file`, `content_offset`, `content_size_in_bytes` |
| `spec/manifest/entry.rs` | fn: `apply_manifest_list_context` |
| `spec/manifest/mod.rs` | fn: `try_from_avro_bytes` |
| `spec/manifest/writer.rs` | fn: `new`, `add_entry`, `add_delete_entry`, `add_existing_entry`, `update`, `finish` |
| `spec/values/datum.rs` | fn: `new` |
| `spec/values/literal.rs` | fn: `timestamp_nano`, `timestamptz_nano` |
| `spec/values/map.rs` | fn: `pairs`, `storage_capacities` |
| `spec/values/mod.rs` | mod: `datum`, `decimal_utils`, `serde`; use: `serde` |
| `spec/values/primitive.rs` | fn: `promote_to` |
| `spec/values/temporal.rs` | mod: `date`, `time`, `timestamp`, `timestamptz` |
| `spec/schema/cache_charge.rs` | fn: `alias_entries`, `name_index_entries`, `lowercase_name_index_entries`, `hidden_index_capacities`, `accessor_entries`, `identifier_storage_capacity` |
| `spec/schema/mod.rs` | fn: `is_same_schema`, `with_schema_id` |
| `spec/schema/visitor.rs` | fn: `visit_type_with_partner` |
| `arrow/schema.rs` | fn: `variant_path_within`, `visit_schema`, `get_field_id_from_metadata`, `get_arrow_datum`, `get_parquet_stat_min_as_datum`, `get_parquet_stat_max_as_datum` |
| `variant/metadata.rs` | fn: `dictionary` |
| `variant/util.rs` | fn: `slice`, `find` |
| `variant/value.rs` | fn: `from_fields` |
| `variant/write.rs` | field: `JAVA_INT_MAX` |
| `puffin/blob.rs` | field: `r`, `fields`, `snapshot_id`, `sequence_number`, `data`, `properties` |
| `puffin/metadata.rs` | field: `r`, `fields`, `snapshot_id`, `sequence_number`, `offset`, `length`, `properties`, `blobs`; fn: `read` |
| `expr/accessor.rs` | fn: `new`, `position`, `r`, `is_optional`, `is_nested`, `inner`, `is_present`, `get` |
| `expr/mod.rs` | mod: `accessor`, `visitors` |
| `expr/predicate.rs` | field: `MAX_PREDICATE_DEPTH`; fn: `new`, `new_unchecked`, `and`, `or`, `negate`, `test_bound_predicate_serialize_diserialize` |
| `expr/visitors/aggregate_evaluator.rs` | fn: `count`, `min`, `max`, `op`, `term`, `new`, `create`, `update`, `results` |
| `expr/visitors/bound_predicate_visitor.rs` | fn: `visit` |
| `expr/visitors/expression_evaluator.rs` | struct: `ExpressionEvaluator`; fn: `new`, `eval` |
| `expr/visitors/inclusive_metrics_evaluator.rs` | struct: `InclusiveMetricsEvaluator`; fn: `eval` |
| `expr/visitors/inclusive_projection.rs` | struct: `InclusiveProjection`; fn: `new`, `project` |
| `expr/visitors/manifest_evaluator.rs` | fn: `new`, `build`, `builder`, `eval`; struct: `ManifestEvaluator` |
| `expr/visitors/mod.rs` | mod: `bound_predicate_visitor`, `expression_evaluator`, `inclusive_metrics_evaluator`, `inclusive_projection`, `manifest_evaluator`, `page_index_evaluator`, `residual_evaluator`, `rewrite_not`, `row_group_metrics_evaluator`, `strict_metrics_evaluator`, `strict_projection` |
| `expr/visitors/page_index_evaluator.rs` | enum: `PageNullCount`; struct: `PageIndexEvaluator`; fn: `new`, `eval`, `eq_keeps_page`, `in_keeps_page`, `predicate_can_prune_pages` |
| `expr/visitors/predicate_visitor.rs` | fn: `visit` |
| `expr/visitors/residual_evaluator.rs` | struct: `ResidualEvaluator`; fn: `unpartitioned`, `of`, `residual_for`, `residual_bound_for` |
| `expr/visitors/row_group_metrics_evaluator.rs` | struct: `RowGroupMetricsEvaluator`; fn: `eval` |
| `expr/visitors/strict_metrics_evaluator.rs` | struct: `StrictMetricsEvaluator`; fn: `eval` |
| `expr/visitors/strict_projection.rs` | struct: `StrictProjection`; fn: `new`, `strict_project` |
| `io/mod.rs` | fn: `is_truthy` |
| `io/storage/memory.rs` | fn: `created_at_millis` |

## Order of work

1. Refactors inside `iceberg`, one commit each: catalog value types into files of their own, the two
   delete-file functions, `strip_trailing_slash`, `read_from_measured`, the tests that need an upper
   layer.
2. One commit for each crate, from the bottom: error, Avro, I/O, format, expressions. Files move with
   `git mv` and `split/split_crates.py` rewrites their paths.
3. `split/split_crates.py check` compares every moved file with its original.

## Constraints that shaped the result

- **Two maps stay where they are.** `crates/iceberg/src/spec/manifest/map.md` and
  `crates/iceberg/src/variant/map.md` have rows in `scripts/docs_links_allowlist.txt`, and that check
  fails on a row whose file has gone. This package does not edit files outside the vendored tree. The
  two maps keep their place and link to the new one. The other maps move with their code.
- **One dependency has a second name in the format crate.** `.typos.toml` excludes `spec/schema/mod.rs`
  by its exact path, because the spelling check takes the name of the bidirectional-map crate for a
  mistake. The moved file is no longer excluded, so the format manifest declares that dependency as
  `bidirectional_map`. Package and version are the same.

Both go away when the three path rows in those two files follow the move.
