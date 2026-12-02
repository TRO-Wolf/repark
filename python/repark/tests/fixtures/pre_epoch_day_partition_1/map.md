# `python/repark/tests/fixtures/pre_epoch_day_partition_1` map

The old-value fixtures of PRE-EPOCH-DAY-PARTITION-1: two Hadoop-layout Iceberg tables that RePark main
`2e9623e3` wrote at the canonical `/tmp/repark-pre-epoch-day-partition-1/wh/db` paths, with the day transform
that sent a pre-1970 value in the last second before midnight to the next day. The pin test and the recorder
copy them back to the canonical path before reading, so the absolute file URIs stay valid. Never rewrite them
with a fixed head: they are the files "already written with the old value" (owner, 2026-12-01).

## Contents

- [`old_ts/`](old_ts) — `(id INT, ts TIMESTAMP) PARTITIONED BY (days(ts))`, the eight rows of
  `_pre_epoch_day_partition_1_cells.ROWS`. Main stored ids 1 and 2 (`1969-12-30 23:59:59.5` and `.000001`)
  under `1969-12-31` and id 8 (`1968-12-31 23:59:59.5`) under `1969-01-01`; Spark stores the date of the value.
- [`old_ntz/`](old_ntz) — the same rows as `TIMESTAMP_NTZ`, with the same old values.
