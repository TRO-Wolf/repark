# Golden metadata tests

Tests for the [golden metadata recorder](../../src/repark_parity/icegolden/map.md). They need
fastavro and PyArrow, and no engine or JVM.

| File | Covers |
|---|---|
| `golden_table.py` | Write a small Iceberg table with identifiers drawn from a seed |
| `test_golden_canon.py` | Equal recordings for different identifiers and row order, one test per kind of change, findings, dropped tables, ordinals |
| `test_golden_decode.py` | Deletion vector containers and checksum, Puffin and Parquet footers, row reads by field ID, row lineage |
| `test_golden_compare.py` | Exact and logical comparison, different scripts, report order |
| `test_golden_cli.py` | Exit codes and messages of the commands, the zoo, snapshot placeholders |
| `test_golden_baseline.py` | Digests, the recorded script, the steps that refuse, and the exact set of differences from Spark |

Up: [package map](../../map.md).
