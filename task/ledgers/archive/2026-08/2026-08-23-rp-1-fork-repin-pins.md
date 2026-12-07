# rp-1-fork-repin pin binding: one line per clause, read and verified by scripts/check_ledger_grammar.py rule B.

C-001: none (records)
C-002: none (records)
C-003: crates/repark-iceberg/src/catalog/tests/namespace_scoped.rs
C-005: crates/repark-spark/tests/unit/metadata_tables.rs, crates/repark-sql/tests/ansi/introspection.rs
C-007: crates/repark-spark/tests/unit/call.rs::call_mor1_compacts_below_sparks_min_input_files_floor, crates/repark-spark/tests/unit/call.rs::call_rpdf_compacts_at_sparks_min_input_files_floor
C-008: crates/repark-spark/tests/unit/call.rs
C-009: crates/repark-spark/tests/unit/call.rs::call_expire_splits_content_files_like_spark
C-010: crates/repark-iceberg/src/write/merge/tests/occ.rs::commit_row_delta_snapshot_rejects_concurrent_replace_compaction_of_referenced_file
C-011: crates/repark-iceberg/src/catalog/tests/catalog.rs::create_table, crates/repark-iceberg/src/catalog/tests/catalog.rs::empty_invalidate_is_noop_not_full_rebuild, crates/repark-iceberg/src/catalog/tests/catalog.rs::full_rebuild_lists_every_namespace, crates/repark-iceberg/src/catalog/tests/catalog.rs::incremental_provider_preserves_oob_staleness_residual, crates/repark-iceberg/src/catalog/tests/catalog.rs::list_tables, crates/repark-iceberg/src/catalog/tests/catalog.rs::rebuild_same_catalog_heals_oob_and_stays_repark_provider
C-012: crates/repark-spark/tests/unit/metadata_tables.rs::metadata_table_projection_honor_all_types
