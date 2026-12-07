# rp-65-idless-repin-1 pin binding: one line per clause, read and verified by scripts/check_ledger_grammar.py rule B.

C-001: crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_string_column_read_as_binary_reads_its_raw_bytes_through_both_doors, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_string_column_read_as_binary_answers_a_null_test_an_inequality_and_a_prefix, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_string_column_read_as_binary_refuses_equality_ordering_and_in_as_equality, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_binary_column_read_as_string_answers_null_tests_an_inequality_and_both_prefixes, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_binary_column_read_as_string_refuses_equality_and_ordering, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::an_overflowing_narrowed_decimal_is_loud_under_a_filter, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::the_same_files_with_a_name_mapping_read_the_pair_by_name, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_reordered_same_type_file_reads_by_name_with_a_mapping_control, crates/repark-sql/tests/cross_door/idless_toplevel_door.rs::a_reordered_file_refuses_by_position_without_a_mapping
C-002: python/repark/tests/iceberg/test_ice_idless_toplevel_1.py::test_a_string_column_read_as_binary_keeps_its_bytes_and_refuses_equality, python/repark/tests/iceberg/test_ice_idless_toplevel_1.py::test_a_binary_column_read_as_string_answers_its_null_test_and_prefixes
C-003: none (records)
C-004: none (records)
C-005: none (records)
C-006: none (records)
C-007: none (records)
C-008: none (records)
