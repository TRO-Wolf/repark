# Fewer requests to the catalog service

Written December 22, 2026: the measurement and the design before the code, and the results after it.
The tests that count requests are `python/repark/tests/iceberg/test_catalog_requests_1.py` and
`test_catalog_interleave_1.py`, and `crates/repark-iceberg/src/catalog/tests/statement_tables.rs`.
Nothing here was run on AWS.

## How it was measured

The real Glue and S3 Tables clients of the wheel talk to the local stand-in of both services
(`python/repark/tests/iceberg/_fake_table_service.py`, with the write operations of
`_fake_catalog_writes.py`). The stand-in records every request. A second run of the same script under
`gdb`, with a breakpoint on every `Catalog` method of the two AWS catalogs, names the method and the
function that called it for each request. Counts are catalog requests; reads and writes of files in
storage are not counted.

Spark was measured the same way: Spark 4.1.2 with the Iceberg 1.11.0 runtime and its `GlueCatalog`,
pointed at the same stand-in (`glue.endpoint`, `s3.endpoint`, path-style access, the AWS SDK bundle
2.29.52 from the ivy cache), with `cache-enabled` on and off. Iceberg 1.11.0 has no S3 Tables catalog, so
Spark has no S3 Tables column.

Each statement runs after the ones above it in the same session, on one table `other.n1` (and a source
table `own.t`), as in the owner's probe.

## Before

The CI wheel (`wheel-ci`) of `staging` at `1a12972f9`; the base of this change, `7f1acdf6e`, changes only
Markdown files after it.

| Statement | S3 Tables, Spark door | Glue, Spark door | Spark, Glue, cache on | Spark, Glue, cache off |
|---|---:|---:|---:|---:|
| Session start, two namespaces | 3 | 3 | 0 | 0 |
| Session start, 1, 50, 500 namespaces | 2, 51, 501 | 2, 51, 501 | 0 | 0 |
| `SELECT * FROM t` | 1 | 1 | 1 | 2 |
| join of two tables | 2 | 2 | 1 | 4 |
| `tableExists` | 2 | 2 | 0 | 1 |
| `tableExists` of an absent table | 2 | 2 | 1 | 1 |
| `SELECT` of an absent table | 0 | 0 | 1 | 1 |
| `CREATE TABLE` | 8 | 6 | 13 | 13 |
| `INSERT INTO t VALUES` | 14 | 14 | 4 | 5 |
| `UPDATE`, copy-on-write | 14 | 14 | 4 | 5 |
| `DELETE`, copy-on-write | 12 | 12 | 4 | 5 |
| `MERGE`, copy-on-write, one source | 17 | 17 | 4 | 7 |
| `INSERT OVERWRITE ... SELECT` | 13 | 13 | 4 | 7 |
| `ALTER TABLE ADD COLUMN` | 7 | 7 | 5 | 7 |
| `ALTER TABLE SET TBLPROPERTIES` | 4 | 4 | 5 | 7 |
| `UPDATE`, merge-on-read | 14 | 14 | 4 | 5 |
| `DELETE`, merge-on-read | 12 | 12 | 4 | 5 |
| `MERGE`, merge-on-read | 16 | 16 | 4 | 7 |
| `df.writeTo(t).create()` | 15 | 10 | 5 | 8 |
| `df.writeTo(t).append()` | 17 | 17 | 5 | 8 |
| CTAS | 12 | 7 | 5 | 7 |
| `DROP TABLE` | 5 | 5 | 1 | 2 |
| `SHOW TABLES IN` | 2 | 2 | 2 | 2 |
| `listTables` | 2 | 2 | 2 | 2 |

| Statement, native door | S3 Tables | Glue |
|---|---:|---:|
| `SELECT` | 2 | 2 |
| `CREATE TABLE` | 3 | 2 |
| `INSERT` | 6 | 6 |
| `DELETE` | 6 | 6 |
| `DROP TABLE` | 4 | 4 |

Spark's counts with the cache on depend on what the statements before loaded: a table loaded in the last
30 seconds is not asked for again. Spark's `CREATE TABLE` asks for the namespace seven times and for the
table three times before it creates it. With the cache on, a Spark write sends the reload before the
commit, the update, and one more load after it, which refreshes the cache.

### Every request before, with its sender

S3 Tables, Spark door. The sender is the nearest RePark function below the `Catalog` call, then its caller.
Glue sends the same requests, except where noted after the lists.

#### Session start, two namespaces — 3 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | ListNamespaces | `list_namespaces` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 2 | ListTables own | `list_tables` | `IcebergSchemaProvider::table ← catalog::provider::freeze_fork_name_directory` |
| 3 | ListTables other | `list_tables` | `IcebergSchemaProvider::table ← catalog::provider::freeze_fork_name_directory` |

`list_namespaces` below each namespace is also called, once per namespace; both clients answer it
without a request.

#### SELECT * FROM t — 1 request

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |

#### join of two tables — 2 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 2 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |

#### tableExists — 2 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetNamespace other | `namespace_exists` | `core::session::ReparkSession::table_exists` |
| 2 | GetTable other.t | `table_exists` | `core::session::ReparkSession::table_exists` |

#### CREATE TABLE — 8 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `table_exists` | `create_table::execute_schema_create ← create_table::execute_create_table` |
| 2 | GetNamespace other | `get_namespace` | `create_table::validate_service_managed_create ← create_table::execute_schema_create` |
| 3 | CreateTable other | `create_table` | `create_table::execute_schema_create ← create_table::execute_create_table` |
| 4 | GetTable other.n1 | `create_table` | `create_table::execute_schema_create ← create_table::execute_create_table` |
| 5 | UpdateTableMetadataLocation other.n1 | `create_table` | `create_table::execute_schema_create ← create_table::execute_create_table` |
| 6 | GetNamespace other | `namespace_exists` | `catalog::provider::listed_namespace_schema ← catalog::provider::prepare_namespace_schema` |
| 7 | GetNamespace other | `namespace_exists` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 8 | ListTables other | `list_tables` | `catalog::unlisted_schema::TableListing::tables ← IcebergSchemaProvider::table` |

#### INSERT INTO t VALUES — 14 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `load_table` | `router::nested_ns::refuse_at ← router::nested_ns::refuse` |
| 2 | GetTable other.n1 | `load_table` | `insert_by_name::evolution::routes_positional_by_name ← router::execute_insert_routed` |
| 3 | GetTable other.n1 | `load_table` | `void_type::insert_source_types::refuse_insert_source_types ← void_type::refuse_insert_source_types` |
| 4 | GetTable other.n1 | `load_table` | `insert_arity::refuse_if_short_values ← router::execute_insert_routed` |
| 5 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← catalog_ops::refuse_encrypted_write_target` |
| 6 | GetTable other.n1 | `load_table` | `void_type::ltz_values_store::load_table_schema ← void_type::ltz_values_store::load_presented` |
| 7 | GetTable other.n1 | `load_table` | `void_type::refuse_non_null_void_values ← void_type::refuse_insert_void_values` |
| 8 | GetTable other.n1 | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 9 | GetTable other.n1 | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 10 | GetTable other.n1 | `load_table` | `write::encryption::refuse_encrypted_write ← spark_ast::execute_passthrough_inner` |
| 11 | GetTable other.n1 | `load_table` | `IcebergTableProvider::load_table_with_current_schema ← IcebergTableProvider::insert_into` |
| 12 | GetTable other.n1 | `load_table` | `txn::Transaction::commit ← spark_ast::execute_passthrough_inner` |
| 13 | GetTable other.n1 | `update_table` | `txn::Transaction::commit ← spark_ast::execute_passthrough_inner` |
| 14 | UpdateTableMetadataLocation other.n1 | `update_table` | `txn::Transaction::commit ← spark_ast::execute_passthrough_inner` |

#### UPDATE (copy-on-write) — 14 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `load_table` | `router::nested_ns::refuse_at ← router::nested_ns::refuse` |
| 2 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 3 | GetTable other.n1 | `load_table` | `write::position_delete::refuse_mor_unpartitioned_multi_spec_dml ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 4 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← catalog_ops::refuse_encrypted_write_target` |
| 5 | GetTable other.n1 | `load_table` | `update_cast::load_update_target ← update_cast::refuse_cast_then_fold_nested` |
| 6 | GetTable other.n1 | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 7 | GetTable other.n1 | `load_table` | `write::predicate_dml::plain::plain_identity_needs_fork ← spark_ast::try_execute_identity_dml` |
| 8 | GetTable other.n1 | `load_table` | `spark_ast::canonicalize_identity_selection ← spark_ast::try_execute_identity_dml` |
| 9 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 10 | GetTable other.n1 | `load_table` | `write::position_delete::refuse_mor_unpartitioned_multi_spec_dml ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 11 | GetTable other.n1 | `load_table` | `write::predicate_dml::execute_identity_update ← write::predicate_dml::execute_predicate_dml` |
| 12 | GetTable other.n1 | `load_table` | `write::predicate_dml::cow_commit::commit_identity_cow ← write::predicate_dml::execute_identity_update` |
| 13 | GetTable other.n1 | `update_table` | `write::predicate_dml::cow_commit::commit_identity_cow ← write::predicate_dml::execute_identity_update` |
| 14 | UpdateTableMetadataLocation other.n1 | `update_table` | `write::predicate_dml::cow_commit::commit_identity_cow ← write::predicate_dml::execute_identity_update` |

The merge-on-read `UPDATE` sends the same 14.

#### DELETE (copy-on-write) — 12 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 2 | GetTable other.n1 | `load_table` | `write::position_delete::refuse_mor_unpartitioned_multi_spec_dml ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 3 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← catalog_ops::refuse_encrypted_write_target` |
| 4 | GetTable other.n1 | `load_table` | `write::meta_delete::plan_metadata_delete ← write::meta_delete::try_metadata_delete` |
| 5 | GetTable other.n1 | `load_table` | `write::predicate_dml::plain::plain_identity_needs_fork ← spark_ast::try_execute_identity_dml` |
| 6 | GetTable other.n1 | `load_table` | `spark_ast::canonicalize_identity_selection ← spark_ast::try_execute_identity_dml` |
| 7 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 8 | GetTable other.n1 | `load_table` | `write::position_delete::refuse_mor_unpartitioned_multi_spec_dml ← normalize::refuse_mor_unpartitioned_multi_spec_dml` |
| 9 | GetTable other.n1 | `load_table` | `write::predicate_dml::execute_predicate_dml ← spark_ast::try_execute_identity_dml` |
| 10 | GetTable other.n1 | `load_table` | `write::predicate_dml::cow_commit::commit_identity_cow ← write::predicate_dml::execute_predicate_dml` |
| 11 | GetTable other.n1 | `update_table` | `write::predicate_dml::cow_commit::commit_identity_cow ← write::predicate_dml::execute_predicate_dml` |
| 12 | UpdateTableMetadataLocation other.n1 | `update_table` | `write::predicate_dml::cow_commit::commit_identity_cow ← write::predicate_dml::execute_predicate_dml` |

The merge-on-read `DELETE` sends the same 12.

#### MERGE (copy-on-write), target and one source — 17 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `load_table` | `router::nested_ns::refuse_at ← router::nested_ns::refuse` |
| 2 | GetTable other.n1 | `load_table` | `merge::nested_assign::merge_target_schema ← merge::nested_assign::fold_merge_clauses` |
| 3 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← merge::execute_merge` |
| 4 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 5 | GetTable other.n1 | `load_table` | `merge_fragments::rewrite_merge_fragments ← merge_fragments::maybe_rewrite_merge_fragments` |
| 6 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 7 | GetTable other.n1 | `load_table` | `write::merge::execute_merge_inner ← write::merge::execute_spark_merge` |
| 8–14 | GetTable own.t, seven times | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 15 | GetTable other.n1 | `load_table` | `txn::Transaction::commit ← write::merge::copy_on_write::plan_and_commit_cow` |
| 16 | GetTable other.n1 | `update_table` | `txn::Transaction::commit ← write::merge::copy_on_write::plan_and_commit_cow` |
| 17 | UpdateTableMetadataLocation other.n1 | `update_table` | `txn::Transaction::commit ← write::merge::copy_on_write::plan_and_commit_cow` |

The merge-on-read `MERGE` sends one load of `own.t` fewer.

#### INSERT OVERWRITE ... SELECT — 13 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `load_table` | `router::nested_ns::refuse_at ← router::nested_ns::refuse` |
| 2 | GetTable other.n1 | `load_table` | `insert_by_name::evolution::routes_positional_by_name ← router::execute_insert_routed` |
| 3 | GetTable other.n1 | `load_table` | `void_type::insert_source_types::refuse_insert_source_types ← void_type::refuse_insert_source_types` |
| 4 | GetTable other.n1 | `load_table` | `dml_target::resolve_dml_target ← catalog_ops::refuse_encrypted_write_target` |
| 5 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 6 | GetTable other.n1 | `load_table` | `insert_overwrite::try_resolve_iceberg_overwrite_target ← insert_overwrite::insert_overwrite_from_staged_source` |
| 7 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 8 | GetTable other.n1 | `load_table` | `txn::Transaction::commit ← write::write_options::commit_overwrite_replace_all_with_summary` |
| 9 | GetTable other.n1 | `update_table` | `txn::Transaction::commit ← write::write_options::commit_overwrite_replace_all_with_summary` |
| 10 | UpdateTableMetadataLocation other.n1 | `update_table` | `txn::Transaction::commit ← write::write_options::commit_overwrite_replace_all_with_summary` |
| 11 | GetNamespace other | `namespace_exists` | `catalog::provider::listed_namespace_schema ← catalog::provider::prepare_namespace_schema` |
| 12 | GetNamespace other | `namespace_exists` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 13 | ListTables other | `list_tables` | `catalog::unlisted_schema::TableListing::tables ← IcebergSchemaProvider::table` |

#### ALTER TABLE ADD COLUMN — 7 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `load_table` | `write::alter::apply_schema_changes ← alter::flush_schema_batch` |
| 2 | GetTable other.n1 | `load_table` | `txn::Transaction::commit ← write::alter::apply_schema_changes_on_table` |
| 3 | GetTable other.n1 | `update_table` | `txn::Transaction::commit ← write::alter::apply_schema_changes_on_table` |
| 4 | UpdateTableMetadataLocation other.n1 | `update_table` | `txn::Transaction::commit ← write::alter::apply_schema_changes_on_table` |
| 5 | GetNamespace other | `namespace_exists` | `catalog::provider::listed_namespace_schema ← catalog::provider::prepare_namespace_schema` |
| 6 | GetNamespace other | `namespace_exists` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 7 | ListTables other | `list_tables` | `catalog::unlisted_schema::TableListing::tables ← IcebergSchemaProvider::table` |

`ALTER TABLE SET TBLPROPERTIES` sends requests 1 to 4 and one more load, without the name refresh.

#### df.writeTo(t).create() — 15 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 2 | GetNamespace other | `namespace_exists` | `core::session::ReparkSession::table_exists` |
| 3 | GetTable other.w1 | `table_exists` | `core::session::ReparkSession::table_exists` |
| 4 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 5 | GetTable other.w1 | `table_exists` | `ctas::execute_ctas ← router::execute_inner` |
| 6 | GetNamespace other | `get_namespace` | `ctas::validate_service_managed_target ← ctas::execute_ctas` |
| 7 | CreateTable other | `create_table` | `ctas::execute_ctas_service_managed ← ctas::execute_ctas` |
| 8 | GetTable other.w1 | `create_table` | `ctas::execute_ctas_service_managed ← ctas::execute_ctas` |
| 9 | UpdateTableMetadataLocation other.w1 | `create_table` | `ctas::execute_ctas_service_managed ← ctas::execute_ctas` |
| 10 | GetTable other.w1 | `load_table` | `txn::Transaction::commit ← write::append::commit_append` |
| 11 | GetTable other.w1 | `update_table` | `txn::Transaction::commit ← write::append::commit_append` |
| 12 | UpdateTableMetadataLocation other.w1 | `update_table` | `txn::Transaction::commit ← write::append::commit_append` |
| 13 | GetNamespace other | `namespace_exists` | `catalog::provider::listed_namespace_schema ← catalog::provider::prepare_namespace_schema` |
| 14 | GetNamespace other | `namespace_exists` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 15 | ListTables other | `list_tables` | `catalog::unlisted_schema::TableListing::tables ← IcebergSchemaProvider::table` |

#### df.writeTo(t).append() — 17 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 2 | GetNamespace other | `namespace_exists` | `core::session::ReparkSession::table_exists` |
| 3 | GetTable other.w1 | `table_exists` | `core::session::ReparkSession::table_exists` |
| 4 | GetTable own.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 5 | GetTable other.w1 | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 6 | GetTable other.w1 | `load_table` | `router::nested_ns::refuse_at ← router::nested_ns::refuse` |
| 7 | GetTable other.w1 | `load_table` | `void_type::insert_source_types::refuse_insert_source_types ← void_type::refuse_insert_source_types` |
| 8 | GetTable other.w1 | `load_table` | `dml_target::resolve_dml_target ← catalog_ops::refuse_encrypted_write_target` |
| 9 | GetTable other.w1 | `load_table` | `void_type::refuse_non_null_void_values ← void_type::refuse_insert_void_values` |
| 10 | GetTable other.w1 | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 11 | GetTable other.w1 | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 12 | GetTable other.w1 | `load_table` | `write::encryption::refuse_encrypted_write ← spark_ast::execute_passthrough_inner` |
| 13 | GetTable other.w1 | `load_table` | `write::insert_defaults::fill_insert_plan ← spark_ast::execute_passthrough_inner` |
| 14 | GetTable other.w1 | `load_table` | `IcebergTableProvider::load_table_with_current_schema ← IcebergTableProvider::insert_into` |
| 15 | GetTable other.w1 | `load_table` | `txn::Transaction::commit ← spark_ast::execute_passthrough_inner` |
| 16 | GetTable other.w1 | `update_table` | `txn::Transaction::commit ← spark_ast::execute_passthrough_inner` |
| 17 | UpdateTableMetadataLocation other.w1 | `update_table` | `txn::Transaction::commit ← spark_ast::execute_passthrough_inner` |

#### CTAS — 12 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.made | `table_exists` | `ctas::execute_ctas ← router::execute_inner` |
| 2 | GetNamespace other | `get_namespace` | `ctas::validate_service_managed_target ← ctas::execute_ctas` |
| 3 | GetTable other.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| 4 | CreateTable other | `create_table` | `ctas::execute_ctas_service_managed ← ctas::execute_ctas` |
| 5 | GetTable other.made | `create_table` | `ctas::execute_ctas_service_managed ← ctas::execute_ctas` |
| 6 | UpdateTableMetadataLocation other.made | `create_table` | `ctas::execute_ctas_service_managed ← ctas::execute_ctas` |
| 7 | GetTable other.made | `load_table` | `txn::Transaction::commit ← write::append::commit_append` |
| 8 | GetTable other.made | `update_table` | `txn::Transaction::commit ← write::append::commit_append` |
| 9 | UpdateTableMetadataLocation other.made | `update_table` | `txn::Transaction::commit ← write::append::commit_append` |
| 10 | GetNamespace other | `namespace_exists` | `catalog::provider::listed_namespace_schema ← catalog::provider::prepare_namespace_schema` |
| 11 | GetNamespace other | `namespace_exists` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 12 | ListTables other | `list_tables` | `catalog::unlisted_schema::TableListing::tables ← IcebergSchemaProvider::table` |

#### DROP TABLE — 5 requests

| # | Request | Client call | Sent from |
|---:|---|---|---|
| 1 | GetTable other.n1 | `drop_table` | `namespace_ddl::execute_drop_table ← router::execute_inner` |
| 2 | DeleteTable other.n1 | `drop_table` | `namespace_ddl::execute_drop_table ← router::execute_inner` |
| 3 | GetNamespace other | `namespace_exists` | `catalog::provider::listed_namespace_schema ← catalog::provider::prepare_namespace_schema` |
| 4 | GetNamespace other | `namespace_exists` | `iceberg_datafusion::catalog::discover_namespaces ← IcebergCatalogProvider::try_new_with_scope` |
| 5 | ListTables other | `list_tables` | `catalog::unlisted_schema::TableListing::tables ← IcebergSchemaProvider::table` |

#### Native door

| Statement | # | Request | Client call | Sent from |
|---|---:|---|---|---|
| `SELECT` | 1, 2 | GetTable other.t | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table`, once per planning pass |
| `CREATE TABLE` | 1–3 | CreateTable, GetTable, UpdateTableMetadataLocation | `create_table` | `IcebergSchemaProvider::register_table`, on its own thread |
| `INSERT` | 1, 2 | GetTable other.nn | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| | 3 | GetTable other.nn | `load_table` | `IcebergTableProvider::load_table_with_current_schema ← IcebergTableProvider::insert_into` |
| | 4 | GetTable other.nn | `load_table` | `txn::Transaction::commit ← binding::arrow_export::StreamingBatchReader::next` |
| | 5, 6 | GetTable, UpdateTableMetadataLocation | `update_table` | `txn::Transaction::commit ← binding::arrow_export::StreamingBatchReader::next` |
| `DELETE` | 1–6 | as `INSERT` | | `IcebergTableProvider::delete_from`, `IcebergDeleteExec::execute` |
| `DROP TABLE` | 1 | GetTable other.nn | `load_table` | `IcebergSchemaProvider::resolve_table ← IcebergSchemaProvider::table` |
| | 2 | GetTable other.nn | `load_table` | `IcebergSchemaProvider::deregister_table` |
| | 3, 4 | GetTable, DeleteTable | `drop_table` | `IcebergSchemaProvider::deregister_table` |

**Glue.** `update_table` reads the table with `GetTable` and sends `UpdateTable` with its `VersionId`.
`create_table` is one `CreateTable`, without the two requests after it that S3 Tables needs. So
`CREATE TABLE` is 6, `writeTo create` 10 and CTAS 7.

## Design

### Ten lines

1. A statement is a plain-data value, `StatementTables`, opened by the binding for each call into the
   engine and carried by the `DataFrame` it returns, so planning, execution and the stream see the same one.
2. It holds a `TableHandle` per table it has loaded: catalog name, identifier, metadata location, snapshot
   id, table UUID and last-updated time. No client, connection or lock.
3. `EncryptionGuardCatalog`, the wrapper around every catalog RePark builds, answers a load of a table the
   statement has a handle for with the table it loaded for that handle, on both doors.
4. It also remembers that a table was not found, so a `CREATE TABLE` asks once.
5. The commit's reload, the reload of a retried commit, the commit-status check and `REFRESH TABLE` ask the
   catalog every time (`fresh_load`), and every write, create, drop or rename forgets the handle.
6. The update reads the table's pointer again and compares its location with the commit's base before it
   sends the version that read returned, as on `staging`: a version alone does not tell a table that was
   dropped and created again apart (fix round 1).
7. A session start asks only for the namespace list. Every namespace resolves a table by name, with one load.
8. A namespace is listed when a statement first needs a list; that list is kept until a write in the
   namespace or a refresh, as the list taken at the start was. The name refresh after a write asks nothing.
9. A namespace list refused for lack of permission (`AccessDeniedException`) starts the session with a
   warning that names the catalog, the bucket or account, and the reason; any other failure stops it.
10. A failed read of the metadata file keeps its kind, message and retryable flag and adds its cause.

### What a statement is, and where it starts and ends

A statement is the work of one call from the user: one `spark.sql(...)` with its `collect()`, one
`tableExists`, one `writeTo(...).append()`.

| Where | What happens |
|---|---|
| `crates/repark-python/src/fence.rs` `fence` | each binding call opens a statement unless one is open, and closes it on return |
| `crates/repark-core/src/session/write_options.rs` | the `DataFrame` that `sql` returns carries the statement as a session-config extension |
| `crates/repark-python/src/dataframe/mod.rs` `__arrow_c_stream__`, `arrow_export.rs` | the stream of a `DataFrame` enters its statement on every poll, so a native-door `INSERT` that commits while it streams uses it |
| `NamespaceScopedCatalog::scoped` in `catalog/provider.rs` | the vendored schema provider registers and drops tables on its own thread; each call there runs inside the caller's statement |
| `StatementScope` in `crates/repark-python/src/statement_scope.rs`, used by `writer_readwriter.py` and `writer_save.write_table` | the writer calls of the facade (`saveAsTable`, `insertInto`, `writeTo` create, replace, append, overwrite) span several binding calls; one statement spans all of them |

A `DataFrame` that the user keeps and runs later carries the statement it was built in. A later action on
it opens its own statement: the binding call of the action does not find an open one, because the
statement of the `DataFrame` is entered only while it streams. So a held `DataFrame` re-resolves its tables
when it is run again, as before (the held-frame cells are unchanged).

### The handle

| Field | Why it is enough |
|---|---|
| `catalog` | the catalog name in the session; with the identifier it names the table in a plan |
| `ident` | the namespace and table name the statement asked for |
| `metadata_location` | names one version of the table's metadata exactly. Iceberg never rewrites a metadata file, so the location fixes the schema, specs, properties and snapshots the statement planned with |
| `snapshot_id` | the snapshot the statement read; a commit that produced a new one is told apart even by a catalog that reused a location |
| `table_uuid` | a table dropped and created again under the same name has another UUID |
| `last_updated_ms` | a metadata-only change (properties, schema) that kept the snapshot is told apart from the version read |

The guard returns a held table only when the handle still names it (`TableHandle::names`): same
identifier, location, UUID, last-updated time and snapshot. The table object itself stays in the guard
(`StatementLoads`), keyed by the statement and the identifier, and dies with the statement. The handle
holds what the commit needs to check: the commit reloads the table, rebuilds its change on the table it
reloaded, reads the pointer once more inside `update_table` and refuses when its location is not the base,
and sends the version that last read returned; the service refuses the update when another writer has
moved the table since.

### Which loads ask the catalog

| Load | Asks the catalog |
|---|---|
| first load of a table in a statement | yes, and keeps the handle |
| later load of the same table in the same statement | no, unless a write, create, drop, rename or register of that table ran in between |
| load outside any statement (tests, Rust callers) | yes, as before |
| reload before a commit (`Transaction::commit`), the reload of each retry, the commit-status reload | yes, always (`fresh_load`) |
| the reload in `write/sink_offsets.rs` and the fence fallback in `append_fence.rs` | yes, always |
| `REFRESH TABLE` (`refresh_load`) | yes, always |
| `tableExists`, `table_exists` | from the handle when the statement has one; inside a spanning writer statement it is a load, so the write that follows uses it |

`fresh_load` is in the vendored catalog crate (`commit_freshness.rs`) because the transaction is vendored.
It marks the future it wraps, and the guard answers no load under that mark from the statement.

### The pointer read before the update

Each commit reloads the table, builds its change on it, and then, inside `update_table`, reads the table's
pointer (`GetTable`) again, compares its metadata location with the commit's base, writes the new metadata
file and sends the update with the version token (S3 Tables) or `VersionId` (Glue) of that read
(`resolve_commit_base`). That is the protocol of `staging` and of Iceberg's Java client
(`GlueTableOperations.doCommit`: `GetTable`, `checkMetadataLocation`, `UpdateTable` with that version).

The first round of this change left that read out when the commit's reload had read the same location, and
sent the reload's version instead. That was a regression. A version alone does not tell a table that was
dropped and created again apart: Glue numbers the versions of a new table from the start (the stand-in
models it so; AWS is not measured), so a table that another session dropped, created again and committed
to until its version was the one the reload had read passed the compare-and-set and was replaced by the
dropped table's lineage. On `staging` that needs the rebuild to land inside the last round trip; with the
read left out it could land anywhere between the commit's reload and its update, while the commit wrote its
manifests, its manifest list and its metadata file. The review measured it with
`results/i15/rebuilt_meanwhile.py` of the plan folder.

Fix round 1 puts the read back. Two ways were open.

| Way | Requests for a write | What it changes |
|---|---:|---|
| the read before the update, as on `staging` (chosen) | 4 | nothing beyond the two clients' `resolve_commit_base` |
| no reload on the first attempt; the read inside `update_table` is the freshness check, and only a moved pointer makes the commit reload and build again | 3 | the vendored transaction for every catalog |

The second keeps three requests, but its first attempt would build on the statement's table and rely on
the update of every catalog to find a moved base: the local, memory and Hadoop catalogs, the commit-status
check (`check_commit_status_strict`) and `rejected_attempt_landed` would have to be examined for that, a
contended commit would write its manifests, manifest list and metadata file once in vain before it
reloads, and the seven two-session cells would move again. The first is the protocol that `staging` and
Iceberg's Java client already run, and costs one `GetTable` per commit. A version alone is no means,
whatever the number of requests.

**S3 Tables.** The API reference, in the model of `aws-sdk-s3tables` 1.76.0 (the version this repository
builds with; `GetTable`, `UpdateTableMetadataLocation`, `CreateTable`, `DeleteTable`), says of the token
only "The version token of the table." It does not say that a token is never handed out twice for one
table name, so S3 Tables gets the same read. The same reference says that a new metadata location must
begin with the table's warehouse location; that a table created again gets another warehouse location is
not documented, so it is no guard to count on. The stand-in hands out tokens that never repeat;
`RenumberingTableService` in `python/repark/tests/iceberg/_fake_catalog_writes.py` numbers them per table
as Glue does, the case that the documentation does not exclude. A live measurement is planned separately.

**What stays.** A rebuild that lands after the pointer read and before the update, while the metadata file
is written and the update travels, is still accepted when the version is the same again. `staging` and
Iceberg's Java client have the same window; this change does not close it.
`test_catalog_rebuilt_meanwhile_1.py` pins the other two places on both services, for `INSERT`, `UPDATE`,
`DELETE` and `MERGE`: after the data files and after the first metadata file of the commit, the new table
keeps every row that the other session wrote, none of the dropped table's, and its own UUID. The rebuild as
the update arrives is a strict expected failure there.

**Requests, before this change → round 1 → fix round 1**, measured with the same probe on the wheels of
`staging` `1a12972f9`, of `1f578c896` and of this round. Every answer of every statement is the same in
round 1 and in fix round 1. Each update gained its pointer read; nothing else moved. The session start
stays at one request for 1, 50 and 500 namespaces.

| Statement | S3 Tables, Spark door | Glue, Spark door | Spark, Glue, cache on | Spark, Glue, cache off |
|---|---:|---:|---:|---:|
| `SELECT * FROM t` | 1 → 1 → 1 | 1 → 1 → 1 | 1 | 2 |
| join of two tables | 2 → 2 → 2 | 2 → 2 → 2 | 1 | 4 |
| `tableExists` | 2 → 1 → 1 | 2 → 1 → 1 | 0 | 1 |
| `tableExists` of an absent table | 2 → 1 → 1 | 2 → 1 → 1 | 1 | 1 |
| `SELECT` of an absent table | 0 → 1 → 1 | 0 → 1 → 1 | 1 | 1 |
| `CREATE TABLE` | 8 → 5 → 5 | 6 → 3 → 3 | 13 | 13 |
| `INSERT INTO t VALUES` | 14 → 3 → 4 | 14 → 3 → 4 | 4 | 5 |
| `UPDATE`, copy-on-write | 14 → 3 → 4 | 14 → 3 → 4 | 4 | 5 |
| `DELETE`, copy-on-write | 12 → 3 → 4 | 12 → 3 → 4 | 4 | 5 |
| `MERGE`, copy-on-write, one source | 17 → 4 → 5 | 17 → 4 → 5 | 4 | 7 |
| `INSERT OVERWRITE ... SELECT` | 13 → 4 → 5 | 13 → 4 → 5 | 4 | 7 |
| `ALTER TABLE ADD COLUMN` | 7 → 3 → 4 | 7 → 3 → 4 | 5 | 7 |
| `ALTER TABLE SET TBLPROPERTIES` | 4 → 3 → 4 | 4 → 3 → 4 | 5 | 7 |
| `UPDATE`, merge-on-read | 14 → 3 → 4 | 14 → 3 → 4 | 4 | 5 |
| `DELETE`, merge-on-read | 12 → 3 → 4 | 12 → 3 → 4 | 4 | 5 |
| `MERGE`, merge-on-read | 16 → 4 → 5 | 16 → 4 → 5 | 4 | 7 |
| `df.writeTo(t).create()` | 15 → 9 → 10 | 10 → 5 → 5 | 5 | 8 |
| `df.writeTo(t).append()` | 17 → 5 → 6 | 17 → 5 → 6 | 5 | 8 |
| CTAS | 12 → 8 → 9 | 7 → 4 → 4 | 5 | 7 |
| `DROP TABLE` | 5 → 1 → 1 | 5 → 1 → 1 | 1 | 2 |
| `SHOW TABLES IN` | 2 → 2 → 2 | 2 → 2 → 2 | 2 | 2 |
| `listTables` | 2 → 2 → 2 | 2 → 2 → 2 | 2 | 2 |

| Statement, native door | S3 Tables | Glue |
|---|---:|---:|
| `SELECT` | 2 → 1 → 1 | 2 → 1 → 1 |
| `CREATE TABLE` | 3 → 4 → 4 | 2 → 3 → 3 |
| `INSERT` | 6 → 3 → 4 | 6 → 3 → 4 |
| `DELETE` | 6 → 3 → 4 | 6 → 3 → 4 |
| `DROP TABLE` | 4 → 2 → 2 | 4 → 2 → 2 |

`CommitPointers` in `commit_freshness.rs` records, per table, the metadata location that the last pointer
read returned, and holds at most 4096 tables. `drop_table` takes the location to evict from the cache from
that record when it has it; every update, replace and drop forgets it. `#1659` uses the load at the start
of the vendored `do_commit`; that load is the commit's reload, which stays fresh.

### Names without lists

Every namespace is now what #1657 called unlisted: it resolves a table by one load of that name. The
session start asks for the namespace list and nothing else.

A namespace is listed when a statement needs its list: `SHOW TABLES`, `listTables`, `information_schema`,
`DROP NAMESPACE`, the orphan-file guard. A list that succeeded is kept for the session, until a write in
that namespace, `refresh_catalog_provider`, `REFRESH` of the namespace, or a `CREATE` or `DROP` of the
namespace, exactly as the list taken at the start was kept before. The name refresh after a write forgets
the kept list instead of listing again, so it asks nothing; the next listing asks once. A listing that was
refused is not kept, as in #1657. The kept list holds the tables this session created and loses those it
dropped, without a request. Names that the session resolved by load are added to what a native listing
shows, so `SHOW COLUMNS` and `SHOW CREATE TABLE` of the native door, which read `information_schema`, find
a table created after the list was taken.

### B6: when the namespace list is refused

`refused_for_permission` in `catalog/service_error.rs` reads the code out of the error of the list call. Both
SDKs parse the service's error code from the answer: S3 Tables (REST-JSON) from the `x-amzn-ErrorType`
header, Glue (AWS-JSON 1.1) from `__type` in the body. A role without `s3tables:ListNamespaces` gets HTTP 403
with `AccessDeniedException`; a role without `glue:GetDatabases` gets HTTP 400 with `AccessDeniedException`.
Only that code starts the session.

| Answer of the list call | Code | Session |
|---|---|---|
| missing permission, either service | `AccessDeniedException` | starts, with a warning |
| credentials not accepted | `UnrecognizedClientException`, `InvalidSignatureException`, `ExpiredTokenException` | does not start, as before |
| throttled | `ThrottlingException` | does not start |
| service error | `InternalServerErrorException`, `ServiceUnavailableException`, any 5xx | does not start |
| no answer: DNS, connection, timeout | none, a dispatch failure | does not start |
| table bucket not found | `NotFoundException` | does not start |

When the session starts this way the catalog is open: any namespace name gets a schema that resolves by
name, `SHOW NAMESPACES` of the catalog raises with the reason, and every failed request of the catalog names
the catalog and the place it asked.

What a user with a wrong table bucket or account sees, when AWS answers it with a refusal (read from the
service documentation, not measured against AWS; the stand-in answers in the same form):

```
UserWarning: The catalog `c` at table bucket `arn:aws:s3tables:us-east-1:<account>:bucket/shared` refused
the list of its namespaces, so this session looks up each namespace by name when a statement names it and
cannot list the namespaces of this catalog: AccessDeniedException: User: … is not authorized to perform:
s3tables:ListNamespaces on resource: … because no identity-based policy allows the
s3tables:ListNamespaces action
```

and at the first statement:

```
Cannot load table `other.t` from the catalog `c` at table bucket `arn:aws:s3tables:…:bucket/shared`:
AccessDeniedException: User: … is not authorized to perform: s3tables:GetTable on resource: …
```

For Glue the place reads `the Glue Data Catalog of account `<id>` in region `<region>`` when `glue.id` is
set, and `the Glue Data Catalog of the credentials' account in region `<region>`` when it is not. A table
bucket that does not exist in the caller's own account answers `NotFoundException`, and the session does not
start, as before. Its error now names the catalog, the place and the reason, where it was the SDK's debug
dump:

```
The catalog `c` at table bucket `arn:aws:s3tables:us-east-1:<account>:bucket/shared` could not list its
namespaces: NotFoundException: <message>
```

Glue answers a missing catalog with `EntityNotFoundException` in the same text. Every other failure of the
list at the start (credentials, throttling, a service error) gets the same form and still stops the session;
the kind and the retryable flag are kept (`EncryptionGuardCatalog::failed_start`, `start_failure` in
`service_error.rs`). A catalog that is not Glue or S3 Tables has no place and keeps its own text.

### B7: the cause of a failed metadata read

`load_or_fetch_table_metadata` shares one read of a metadata file among concurrent loads. The shared
failure kept the kind, the message and the retryable flag of the error and dropped its source.
`shared_failure` in `table_metadata_cache.rs` now builds the same error again and adds the source, so the
display ends with `, source: <cause>`. Every catalog reads metadata through it: Glue, S3 Tables, the memory
catalog and the hadoop catalog.

### Warnings that reach the user

`notice` in `session_tables/statement.rs` logs the text and queues it, once while it waits. The binding
delivers the queue as Python `UserWarning`s when each call returns and on each batch of a stream. The
listing warning of a namespace is given once per namespace and session (`KeptListings::first_warning`).

## Every load removed, what it did, and where its check is now

| Sender before | Statements | What the load did | Where it is now |
|---|---|---|---|
| `IcebergSchemaProvider::resolve_table`, every load after the first | all | fetched state for planning, once per planning pass | the first load stays; later passes get the same table from the handle |
| `router::nested_ns::refuse_at` | `INSERT`, `UPDATE`, `MERGE`, `INSERT OVERWRITE`, `writeTo` | checked the schema (nested columns) | same check, on the statement's table |
| `insert_by_name::evolution::routes_positional_by_name` | `INSERT`, `INSERT OVERWRITE` | checked the schema (column names) | same check, on the statement's table |
| `void_type::insert_source_types::refuse_insert_source_types`, `void_type::refuse_non_null_void_values`, `void_type::ltz_values_store::load_table_schema` | `INSERT`, `INSERT OVERWRITE`, `writeTo` | checked the schema (void and timestamp columns) | same checks, on the statement's table |
| `insert_arity::refuse_if_short_values` | `INSERT` | checked the schema (arity) | same check, on the statement's table |
| `dml_target::resolve_dml_target` | every write | checked that the table exists and is not encrypted | on the statement's table; at the commit the reload fails if the table is gone, and `EncryptionGuardCatalog::update_table` checks the reloaded base for a key |
| `write::encryption::refuse_encrypted_write` | `INSERT`, `writeTo` | checked the properties (encryption) | on the statement's table, and again on the reloaded base at the commit |
| `write::position_delete::refuse_mor_unpartitioned_multi_spec_dml` | `UPDATE`, `DELETE` | checked the partition specs | same check, on the statement's table |
| `update_cast::load_update_target`, `plain_identity_needs_fork`, `canonicalize_identity_selection` | `UPDATE`, `DELETE` | checked the schema | same checks, on the statement's table |
| `execute_identity_update`, `execute_predicate_dml`, `plan_metadata_delete` | `UPDATE`, `DELETE` | fetched state for planning the rewrite | the statement's table |
| `merge_target_schema`, `rewrite_merge_fragments`, `execute_merge_inner` | `MERGE` | checked the schema and fetched state for planning | the statement's table |
| `insert_overwrite::try_resolve_iceberg_overwrite_target` | `INSERT OVERWRITE` | checked that the target exists and is Iceberg | the statement's table; the commit's reload fails if it is gone |
| `insert_defaults::fill_insert_plan` | `writeTo append` | checked the schema (defaults) | the statement's table |
| `IcebergTableProvider::load_table_with_current_schema` | every insert and delete through the provider | fetched state for writing and checked that the plan's schema is current | the statement's table. Another writer's change after planning is found at the commit: the reload, the change rebuilt on it, and the service's compare-and-set |
| `IcebergSchemaProvider::deregister_table`, load before the drop | native `DROP TABLE` | checked that the table exists | the statement's table |
| `GetTable` inside `drop_table` | `DROP TABLE` | read the metadata location to evict from the cache | from the record of the last pointer read when there is one |
| `GetNamespace` in `ReparkSession::table_exists` | `tableExists`, `writeTo` | checked the namespace before the table | asked only when the table check fails with another error than not-found |
| name refresh after a write: `GetNamespace` twice and `ListTables` | `CREATE TABLE`, `INSERT OVERWRITE`, `ALTER`, `writeTo create`, CTAS, `DROP TABLE` | rebuilt the name directory of the namespace | gone; names resolve by load, and the kept list is forgotten without a request |
| `ListTables` of every namespace at the start | session start | built the name directory | gone; a namespace is listed when a list is needed |

No load that detected another writer's commit was removed: the commit's reload stays, and so does the
pointer read inside `update_table` (fix round 1; see [the pointer read before the update](#the-pointer-read-before-the-update)).

## After

The wheel of this change after its fix round 1 (`maturin build --profile ci`), the same script and
stand-in. Each cell is before → after. Spark's columns are the measurement above; the target is the
brief's. Every answer of every statement is the same as before. Fix round 1 added one `GetTable` to every
commit that sends an update, the pointer read before the update; the table with the counts of round 1
beside them is in [the pointer read before the update](#the-pointer-read-before-the-update).

| Statement | S3 Tables, Spark door | Glue, Spark door | Target | Spark, Glue, cache on | Spark, Glue, cache off |
|---|---:|---:|---:|---:|---:|
| Session start, 1, 50, 500 namespaces | 2 → 1, 51 → 1, 501 → 1 | 2 → 1, 51 → 1, 501 → 1 | 1 | 0 | 0 |
| `SELECT * FROM t` | 1 → 1 | 1 → 1 | 1 | 1 | 2 |
| join of two tables | 2 → 2 | 2 → 2 | 2 | 1 | 4 |
| `tableExists` | 2 → 1 | 2 → 1 | 1 | 0 | 1 |
| `tableExists` of an absent table | 2 → 1 | 2 → 1 | 1 | 1 | 1 |
| `SELECT` of an absent table | 0 → 1 | 0 → 1 | - | 1 | 1 |
| `CREATE TABLE` | 8 → 5 | 6 → 3 | ≤3 | 13 | 13 |
| `INSERT INTO t VALUES` | 14 → 4 | 14 → 4 | 3 | 4 | 5 |
| `UPDATE`, copy-on-write | 14 → 4 | 14 → 4 | 3 | 4 | 5 |
| `DELETE`, copy-on-write | 12 → 4 | 12 → 4 | 3 | 4 | 5 |
| `MERGE`, copy-on-write, one source | 17 → 5 | 17 → 5 | 4 | 4 | 7 |
| `INSERT OVERWRITE ... SELECT` | 13 → 5 | 13 → 5 | 3 + source | 4 | 7 |
| `ALTER TABLE ADD COLUMN` | 7 → 4 | 7 → 4 | 3 | 5 | 7 |
| `ALTER TABLE SET TBLPROPERTIES` | 4 → 4 | 4 → 4 | - | 5 | 7 |
| `UPDATE`, merge-on-read | 14 → 4 | 14 → 4 | 3 | 4 | 5 |
| `DELETE`, merge-on-read | 12 → 4 | 12 → 4 | 3 | 4 | 5 |
| `MERGE`, merge-on-read | 16 → 5 | 16 → 5 | 4 | 4 | 7 |
| `df.writeTo(t).create()` | 15 → 10 | 10 → 5 | - | 5 | 8 |
| `df.writeTo(t).append()` | 17 → 6 | 17 → 6 | 3 + source | 5 | 8 |
| CTAS | 12 → 9 | 7 → 4 | ≤4 | 5 | 7 |
| `DROP TABLE` | 5 → 1 | 5 → 1 | 2 | 1 | 2 |
| `SHOW TABLES IN` | 2 → 2 | 2 → 2 | - | 2 | 2 |
| `listTables` | 2 → 2 | 2 → 2 | - | 2 | 2 |

| Statement, native door | S3 Tables | Glue |
|---|---:|---:|
| `SELECT` | 2 → 1 | 2 → 1 |
| `CREATE TABLE` | 3 → 4 | 2 → 3 |
| `INSERT` | 6 → 4 | 6 → 4 |
| `DELETE` | 6 → 4 | 6 → 4 |
| `DROP TABLE` | 4 → 2 | 4 → 2 |

Where a cell is above its target:

- **Every write, one above its target** (`INSERT`, `UPDATE`, `DELETE`, `ALTER TABLE` 4; `MERGE` and
  `INSERT OVERWRITE` 5; `writeTo(t).append()` 6): the statement's load, the commit's reload, the pointer
  read before the update, and the update. The pointer read is the request that the brief's count leaves
  out. It protects a table that another session dropped and created again while the commit was built: its
  location is not the commit's base, so the update is refused and the commit is built again on the new
  table. A version alone cannot tell (fix round 1). Spark with its cache on sends the same 4.
- **S3 Tables `CREATE TABLE`, 5**: the service's three (`CreateTable`, the `GetTable` for the location it
  chose, `UpdateTableMetadataLocation`) and the two checks that give `TABLE_ALREADY_EXISTS` and
  `SCHEMA_NOT_FOUND`. Glue needs one request to create, so it meets the target.
- **S3 Tables CTAS, 9**: the five of `CREATE TABLE`, the load of the source, and the rows committed as a
  second version (reload, pointer read and update). Glue creates the table with its rows in one `CreateTable`.
- **`INSERT OVERWRITE` and `writeTo(t).append()`**: the source is a table, loaded once in the statement
  (`MERGE` too). `append()` loads its source twice: `spark.table(...)` is a statement of its own, and the
  `DataFrame` it returns is resolved again when the append runs it, as every held `DataFrame` is.
- **`df.writeTo(t).create()`** (no target in the brief): the source twice, for the same reason, the check
  that the target does not exist, the namespace check and the create; S3 Tables adds its protocol and the
  rows' commit.
- **Native `CREATE TABLE`**: one `GetTable` more than before, the existence check; before, the list taken
  at the start answered it.

`DROP TABLE` on the Spark door sends only `DeleteTable` here: the location to evict from the metadata cache
comes from the record of this process's last pointer read of the table (`SELECT` ran just before). After a
write, whose update forgets the record, it reads the pointer once, as `test_catalog_requests_1.py` pins.

## What a retry costs

A retried commit loads the table again, reads the pointer before its update and sends the update again:
three requests per retry, counted apart from the table above. `test_a_retried_commit_loads_the_table_again`
pins the sequence for both clients: load, reload, pointer read, update refused, reload, pointer read,
update.

The vendored lost-reply drills (`crates/catalog/glue/tests/commit_lost_reply_drill` and the S3 Tables
one) count the table reads of one commit at the service. Since fix round 1 they are as on `staging`: the
reload and the pointer read before the update. An update that is resent unchanged after a throttled or a
503 answer reads nothing more; a commit whose reply was lost and is reconciled reads the table once more to
find out, as before.

## Freshness

A statement sees each table as the catalog has it when the statement first names it, and the next
statement asks again. These are the pinned answers about it, listed before the change, and what each shows
after it.

| Pin | What it pins | After |
|---|---|---|
| Matrix `local` family, 67 cells, among them `LC-CREATED`, `LC-WRITTEN`, `LC-BOTH-WRITE`, `LC-DROPPED`, `LC-RECREATED`, `LC-HELD-FRAME`, `LC-SHOW-TABLES` | an open session sees what another session creates, writes, drops and creates again; a collected `DataFrame` keeps its rows | unchanged: every one of the 67 cells has the verdict it had on the base wheel |
| The rest of the matrix, 896 cells | every answer | unchanged: `icematrix diff` of the base and the new matrix, "Moved: 0 cells"; counts EQUAL 804, DIFFERENT 13, REFUSED-UNREGISTERED 2, REFUSED-REGISTERED 11, SPARK-CANNOT 133 on both |
| `python/repark/tests/iceberg/held_frame/` | a held `DataFrame` against a later write, cached and not | unchanged: 520 tests pass on the new build |
| `python/repark/tests/session/test_catalog_staleness.py` | `listTables` sees a create and a drop by another process | unchanged: 6 tests pass on the new build |
| `crates/repark-sql/tests/cross_door/unlisted_namespace.rs` | both doors in a namespace that cannot be listed | unchanged answers; `a_refused_load_names_the_table_and_the_service_reason_once` keeps its text through `dumped_load_failure` (162 of 162 pass) |
| `catalog/tests/catalog_listing.rs` (moved verbatim out of `catalog.rs`, which had reached its size baseline): `live_list_sees_oob_create_and_drop_while_provider_snapshot_stale`; `catalog/tests/catalog.rs`: `invalidate_after_live_table_drop_removes_df_name` | a native listing stays as it was taken until a refresh; a dropped table stays in it | unchanged |
| `catalog/tests/catalog.rs`: `empty_invalidate_is_noop_not_full_rebuild`, `rebuild_same_catalog_heals_oob_and_stays_repark_provider` | an empty invalidation changes nothing; a rebuild catches up | unchanged; each test now lists the namespace before the other process creates its table, because a namespace is listed when first needed |
| `catalog/tests/catalog.rs`: `incremental_provider_preserves_oob_staleness_residual` | a table created by another process is not in the native listing until an invalidation | moved for a namespace not listed yet: the first listing has the table (the intended change). Still pinned for a table created after the listing |
| `catalog/tests/catalog.rs`: `full_rebuild_lists_every_namespace`, `listing_cost_list_tables_loads_no_tables` | the requests of a rebuild | the rebuild lists no tables; the doc comment of the first test ("a full rebuild lists every namespace's tables") is now false |
| `catalog/tests/unlisted_namespace.rs`: `a_listing_names_the_namespace_and_the_reason_once_and_is_asked_again` | a listing that succeeded is kept | still kept; a table created after it is now found by name with one load |
| `catalog/tests/unlisted_namespace.rs`: `the_name_refresh_after_a_write_does_not_fail_and_lists_when_it_may`, `nested_namespaces_fall_back_one_by_one` | the requests of the name refresh and of a listing | the refresh asks nothing, the next listing asks once; the answers are unchanged |
| `catalog/tests/unlisted_namespace.rs`: `a_session_start_lists_the_namespaces_and_no_tables` (was `a_session_start_makes_the_same_catalog_calls_as_before`) and `test_unlisted_namespace_1.py::test_a_session_starts_beside_a_namespace_it_cannot_list` | the requests of a session start | one request |
| `python/repark/tests/session/test_catalog_surface_1.py::test_refresh_table_roundtrip` | a table that the test creates behind the session's back is not found until `refreshTable` | moved, the intended change: it is found before `refreshTable`, as Spark finds it; `refreshTable` still answers `None` (the Spark oracle cell `refreshTable`). The test's docstring, "refreshTable republishes out-of-band creates", is now false |
| `crates/repark-spark/tests/unit/use_ddl.rs`: `refresh_table_rebuilds_provider_and_answers_empty` | a table created behind the session's back is missing from the names and from `SELECT` until `REFRESH TABLE` | moved, the intended change: the namespace is listed after the session's own write, so the names have it, and `SELECT` finds it before `REFRESH TABLE`; `REFRESH TABLE` still answers no rows |
| `crates/repark-spark/tests/unit/describe_table.rs`: `describe_table_short_names_complete_from_session_defaults` | `DESCRIBE TABLE t`, `DESCRIBE TABLE ns.t` and the full name give the same rows | unchanged. It held only because the table, made behind the session's back, was missing from the name directory: the router handed a bare name that resolved in the session to DataFusion, which cannot parse `DESCRIBE TABLE t`. Now every table resolves, so the router hands over only a bare name that resolves to a view (`router.rs`, `describe_table_names_a_view_in_session`). The Spark door qualifies a bare name before it reaches the router, so its answers do not move |
| `docs/design/unlistable-namespace.md` | the same answers in prose | updated where this change moves them |

The one intended move is measured on Spark: a table that another session creates after the start is found by
`SELECT` and `tableExists`, with the cache on and off. `test_a_table_another_session_creates_after_the_start_is_found`
pins it for both clients; on the base wheel it fails with `table 'c.other.late' not found`.

## Two sessions, one table

`test_catalog_interleave_1.py` runs each of `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `INSERT OVERWRITE`,
copy-on-write and merge-on-read, on both clients, while another session deletes a row of the same table at
one of three moments. The stand-in runs the other session's statement at that moment, on the same table.

The three moments:

- **after the first load**: right after this statement's first `GetTable` of the target is answered;
- **after the writes**: when this statement has written its data files and asks the catalog again, before
  the reload of its commit is answered;
- **before the update**: after the reload, before the update request.

The other session runs `DELETE FROM c.other.t WHERE id = 3` on rows `1a 2b 3c`, which sit in one data file.
Rows are shown as id and value. Both clients gave the same outcome and rows in every cell; the table shows
it once. Spark is Spark 4.1.2 with Iceberg 1.11.0 and its Glue catalog on the same stand-in, with one task,
so that its three rows are in one file as RePark's are (with two tasks Spark writes two files, rows 1 and 3
do not share a file, and nothing conflicts).

| Statement | Mode | Moment | RePark before | RePark after | Spark, cache on | Spark, cache off |
|---|---|---|---|---|---|---|
| INSERT | copy-on-write | after the first load | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e |
| INSERT | copy-on-write | after the writes | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e |
| INSERT | copy-on-write | before the update | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e |
| UPDATE | copy-on-write | after the first load | commits, 1u 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| UPDATE | copy-on-write | after the writes | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| UPDATE | copy-on-write | before the update | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| DELETE | copy-on-write | after the first load | commits, 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| DELETE | copy-on-write | after the writes | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| DELETE | copy-on-write | before the update | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| MERGE | copy-on-write | after the first load | commits, 1a 2m 4n | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| MERGE | copy-on-write | after the writes | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| MERGE | copy-on-write | before the update | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| INSERT OVERWRITE | copy-on-write | after the first load | commits, 2m 4n | refused, 1a 2b | commits, 2m 4n | commits, 2m 4n |
| INSERT OVERWRITE | copy-on-write | after the writes | refused, 1a 2b | refused, 1a 2b | commits, 2m 4n | commits, 2m 4n |
| INSERT OVERWRITE | copy-on-write | before the update | refused, 1a 2b | refused, 1a 2b | commits, 2m 4n | commits, 2m 4n |
| INSERT | merge-on-read | after the first load | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e |
| INSERT | merge-on-read | after the writes | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e |
| INSERT | merge-on-read | before the update | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e | commits, 1a 2b 5e |
| UPDATE | merge-on-read | after the first load | commits, 1u 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| UPDATE | merge-on-read | after the writes | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| UPDATE | merge-on-read | before the update | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| DELETE | merge-on-read | after the first load | commits, 2b | commits, 2b | commits, 2b | commits, 2b |
| DELETE | merge-on-read | after the writes | commits, 2b | commits, 2b | commits, 2b | commits, 2b |
| DELETE | merge-on-read | before the update | commits, 2b | commits, 2b | commits, 2b | commits, 2b |
| MERGE | merge-on-read | after the first load | commits, 1a 2m 4n | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| MERGE | merge-on-read | after the writes | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| MERGE | merge-on-read | before the update | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b | refused, 1a 2b |
| INSERT OVERWRITE | merge-on-read | after the first load | commits, 2m 4n | refused, 1a 2b | commits, 2m 4n | commits, 2m 4n |
| INSERT OVERWRITE | merge-on-read | after the writes | refused, 1a 2b | refused, 1a 2b | commits, 2m 4n | commits, 2m 4n |
| INSERT OVERWRITE | merge-on-read | before the update | refused, 1a 2b | refused, 1a 2b | commits, 2m 4n | not measured |

One Spark case was not measured: its driver ran out of memory on the sixtieth case.

**After the writes and before the update**: RePark's outcome and rows are the same before and after, in all
20 cells and on both clients. A refusal is Iceberg's conflict check at the commit ("Found conflicting files
…", "Found new conflicting delete files …", "Found conflicting deleted files …"); before the update the
service refused the first update, the commit loaded again and the check refused.

**After the first load**: seven cells move from a commit to a refusal. Before, a statement loaded the table
up to thirteen times while it was planned, so it planned on whatever the last of those loads saw, and the
other session's commit was already in it. Now it plans on its one load, and the other session's commit is
found at the commit, as Spark finds it. For `UPDATE` and `MERGE` in both modes and `DELETE` in
copy-on-write, Spark refuses too. For `INSERT OVERWRITE` Spark commits at every moment and RePark refused
at two moments before; it now refuses at all three. Spark's overwrite replaces every file without checking
for deleted ones; RePark checks. That difference is older than this change.

`test_catalog_interleave_1.py` pins the outcome and rows of every RePark cell for both clients.

## Answers that change

| Case | Before | After | Spark 4.1.2, Iceberg 1.11.0, Glue |
|---|---|---|---|
| `SELECT` of a table that another process created after the session started | not found until a refresh | found | found, cache on and off (measured) |
| `tableExists` of that table | found (it asked the catalog) | found | found (measured) |
| a table in a namespace that another session created after the start (stand-in cell `LC-CREATED`, S3 Tables) | not found until a refresh | unchanged: not found until a refresh, the open finding SVC-OTHER-SESSION-NAMESPACE | found (Spark on the stand-in) |
| Glue: a table created as `CaseName`, read as `casename` (stand-in cell `LC-QUOTED`) | not found | found, because Glue keeps names in lower case; registered as `glue-names-lower-case` | refused at `CREATE`: `Invalid table identifier` (Spark on the stand-in) |
| native `SHOW TABLES`, `information_schema`, of a namespace not listed yet in the session | the list taken at the start | the list taken now | Spark has no such door; its `SHOW TABLES` asks every time |
| `SELECT` of an absent table | not found, no request | not found, one `GetTable` | not found, one `GetTable` (measured) |
| a session whose namespace list is refused for lack of permission | does not start | starts with a warning | starts; the catalog is not loaded until used (read from the sources) |
| a write while another session commits right after its first load (seven cells above) | commits on the newer state | refused at the commit | refused for `UPDATE`, `DELETE`, `MERGE`; commits for `INSERT OVERWRITE` (measured) |
| a load refused by Glue or S3 Tables in a namespace that lists | the SDK's debug dump | the table, the code and the message | not measured |
| storage refuses the metadata file (Glue, S3 Tables) | no reason | the reason added | not measured |
| native door: a namespace a listing left out | a log line | a `UserWarning` as well | no such door |
| native `CREATE TABLE` | no existence check, the start list answered | one `GetTable` | Spark's `CREATE TABLE` sends 13 requests on the Spark door (measured); it has no native door |

Every other pinned answer is unchanged; see [freshness](#freshness).

## Error texts that change

| Case | Before | After |
|---|---|---|
| Glue or S3 Tables: storage refuses the metadata file | `Cannot load table `other.t`: Failure in doing io operation` | the same, then `, source: PermissionDenied (persistent) at read, context: { … } => S3Error { code: "AccessDenied", … }`, the storage's own answer. Kind and retryable flag unchanged |
| Any catalog that reads metadata through the shared cache (Glue, S3 Tables, memory): a failed read | `<kind> => <message>` | `<kind> => <message>, source: <cause>` |
| The hadoop catalog: the metadata file is refused | `DataInvalid => Failed to read file …/v3.metadata.json: Permission denied (os error 13)` | unchanged: it reads the version file itself before the cache, and its error already named the reason |
| Glue or S3 Tables: a load refused by the service in a namespace that lists | the SDK's debug form: the message three times, every header and the raw body | `Cannot load table `other.t`: AccessDeniedException: <message>`, the text #1657 gave in an unlisted namespace, because every namespace now resolves by name |
| Glue or S3 Tables, after a start whose namespace list was refused (B6) | no session | a load: `Cannot load table `other.t` from the catalog `c` at <place>: <code>: <message>`; any other request: `The catalog `c` at <place> refused the request: <code>: <message>` |
| Glue or S3 Tables: the namespace list at the start fails for another reason than permission (a wrong table bucket or catalog, credentials, throttling, a service error) | the SDK's debug form | `The catalog `c` at <place> could not list its namespaces: <code>: <message>`; the session still does not start; kind and retryable flag unchanged |
| Native door: a namespace that a listing left out | a log line only | the same text as a Python `UserWarning`, once per namespace and session |

`EncryptionGuardCatalog::placed_load` decides the text of a failed load. A not-found answer is passed on
as the service gave it, so every caller still reads it as absent. After a B6 start any other failure names
the catalog and the place. A Glue or S3 Tables catalog built by `catalog/builders.rs` has a place, and every
service failure of a load is named with its table. Any other catalog names a failed load in a namespace
whose listing failed, as before, and in any namespace when the failure is the SDK's debug dump
(`dumped_load_failure`). So the memory and hadoop catalogs keep their texts, and a test catalog that
answers like the services, as in `crates/repark-sql/tests/cross_door/unlisted_namespace.rs`, gets the same
text as Glue and S3 Tables without a listing first.

`<place>` is `table bucket `<arn>`` for S3 Tables and `the Glue Data Catalog of account `<id>` in region
`<region>`` (or `of the credentials' account`) for Glue. The texts are pinned by
`test_a_table_whose_files_are_refused_is_named_and_not_reported_as_absent` (Glue and S3 Tables),
`test_storage_refusal_1.py` (hadoop), `a_shared_failure_keeps_its_kind_its_flag_and_its_cause` (the shared
read), `test_a_refused_list_of_namespaces_starts_the_session_with_a_warning`,
`test_a_wrong_table_bucket_or_account_names_the_catalog_and_the_place_at_the_start` and
`test_a_list_of_namespaces_that_fails_for_another_reason_still_fails_the_session`.

## Not done

- **S3 Tables `CREATE TABLE` is 5 requests, the target was at most 3.** The service needs three:
  `CreateTable`, then `GetTable` for the warehouse location it chose, then
  `UpdateTableMetadataLocation`. RePark also asks whether the table exists (it answers
  `TABLE_ALREADY_EXISTS` and `IF NOT EXISTS`) and whether the namespace exists (`SCHEMA_NOT_FOUND`).
  Reading both answers out of `CreateTable`'s own error would save two; the error classes and their order
  would then depend on the service's codes. Owner decision.
- **S3 Tables CTAS is 8, the target was at most 4.** The five of `CREATE TABLE`, the load of the source,
  and the rows committed as a second version: the commit's reload and its update. Writing the rows into
  the first version, as the Glue path does with one `CreateTable`, would save those two. Not done here.
- **`writeTo(t).append()` loads its source table twice**: once when `spark.table` builds the `DataFrame`,
  which is a statement of its own, and once when the append runs it. A held `DataFrame` is resolved again
  when it runs; Spark loads the source three times with its cache off.
- **Spark was measured on Glue only.** Iceberg 1.11.0 has no S3 Tables catalog.
- **Nothing was run on AWS.** The answers of AWS to a wrong bucket or account are read from the service
  documentation, not measured.
- A native `SHOW TABLES` or `information_schema` query lists every namespace it has not listed yet in the
  session: with 500 namespaces, 500 `ListTables` at the first such query, where the start sent them before.
