# v3-5-dv-compaction pin binding: one line per clause, read and verified by scripts/check_ledger_grammar.py rule B.

C-001: crates/repark-spark/tests/unit/call_v3_dv.rs
C-002: crates/repark-spark/tests/unit/call_v3_dv.rs, crates/repark-spark/tests/unit/v3e3.rs, python/repark/tests/iceberg/test_v3_dv_compaction.py
C-003: crates/repark-spark/tests/unit/call_v3_dv.rs, crates/repark-spark/tests/unit/v3e3.rs, python/repark/tests/iceberg/test_v3_dv_compaction.py
C-004: crates/repark-spark/tests/unit/call_v3_dv.rs::assert_rewrite_count_columns_are_int32, python/repark/tests/iceberg/test_v3_dv_compaction.py
C-005: crates/repark-iceberg/src/write/merge/tests/dv_close.rs::shared_puffin_row_delta_keeps_the_untouched_sibling, crates/repark-spark/tests/unit/v3e3.rs::partitioned_v3_dv_delete_id_1_keeps_the_untouched_sibling
C-006: python/repark-parity/tests/test_plan_1_northstar_fnp_sequence.py
C-007: python/repark/tests/iceberg/test_v3_dv_compaction.py, scripts/ledger_lifecycle.py
