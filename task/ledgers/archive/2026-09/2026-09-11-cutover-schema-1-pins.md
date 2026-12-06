# cutover-schema-1 pin binding: one line per clause, read and verified by scripts/check_ledger_grammar.py rule B.

C-001: python/repark/tests/parity/test_cutover_schema_1.py, scripts/check_rust_file_size.py
C-002: python/repark/tests/parity/test_cutover_schema_1.py, python/repark/tests/types/test_decimal128_parity.py::expected_written
C-003: crates/repark-spark/tests/unit/decimal.rs::pin_int_times_decimal_is_12_2_i128, crates/repark-spark/tests/unit/decimal.rs::pin_mul_single_digit_nullability_non_null_i128, python/repark/tests/parity/test_cutover_schema_1.py, python/repark/tests/types/test_decimal128_parity.py::expected_written
C-004: python/repark/tests/parity/test_cutover_schema_1.py
C-005: python/repark/tests/parity/test_cutover_schema_1.py
C-006: python/repark/tests/parity/test_cutover_schema_1.py
