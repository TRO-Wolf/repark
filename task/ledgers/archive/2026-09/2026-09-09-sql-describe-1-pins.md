# sql-describe-1 pin binding: one line per clause, read and verified by scripts/check_ledger_grammar.py rule B.

C-001: crates/repark-spark/tests/unit/describe_table.rs, python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows
C-002: crates/repark-spark/tests/unit/describe_table.rs, python/repark/tests/iceberg/test_describe_table.py::test_describe_table_extended_sections, python/repark/tests/iceberg/test_describe_table.py::test_describe_table_plain_matches_spark_rows, python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows
C-003: crates/repark-spark/tests/unit/describe_table.rs, python/repark-parity/tests/test_cap_1_source_file_line_cap.py, python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows, scripts/check_rust_file_size.py
C-004: crates/repark-spark/tests/unit/describe_table.rs, python/repark/tests/iceberg/test_describe_table.py::test_describe_missing_table_analysis_exception, python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows
C-005: crates/repark-spark/tests/unit/describe_table.rs, python/repark/tests/iceberg/test_describe_table.py::test_describe_table_properties_redacted, python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows
C-006: crates/repark-spark/tests/unit/describe_table.rs, python/repark/tests/iceberg/test_describe_table.py::test_describe_formatted_is_extended, python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows
C-007: python/repark/tests/iceberg/test_describe_table.py::test_describe_temp_view_answers_spark_rows
