# ref-branch-tag-wap pin binding: one line per clause, read and verified by scripts/check_ledger_grammar.py rule B.

C-001: none (records)
C-002: crates/repark-spark/tests/unit/refs_and_wap.rs::branch_and_tag_read_selectors_resolve_the_ref, crates/repark-sql/src/tests.rs, python/repark/tests/iceberg/test_ref_branch_tag_wap.py
C-003: crates/repark-spark/src/ref_ddl/tests.rs::tag_with_snapshot_retention_refuses, crates/repark-spark/tests/unit/refs_and_wap.rs::branch_snapshot_retention_takes_both_count_and_age_halves, crates/repark-sql/src/ref_ddl/tests.rs::parses_both_snapshot_retention_halves, crates/repark-sql/src/ref_ddl/tests.rs::reversed_snapshot_retention_order_refuses, crates/repark-sql/src/ref_ddl/tests.rs::snapshot_retention_on_a_tag_refuses, python/repark/tests/iceberg/test_ref_branch_tag_wap.py
C-004: crates/repark-spark/tests/unit/ref_ddl.rs::write_to_branch_refuses_loud_naming_fork_gap, python/repark/tests/iceberg/test_ref_branch_tag_wap.py
C-005: crates/repark-spark/tests/unit/refs_and_wap.rs::wap_publish_procedures_and_session_conf_refuse_loud, python/repark/tests/iceberg/test_ref_branch_tag_wap.py
C-006: none (records)
C-007: crates/repark-spark/tests/unit/refs_and_wap.rs::ref_selector_on_the_read_side_of_dml_is_a_read, python/repark/tests/iceberg/test_ref_branch_tag_wap.py
