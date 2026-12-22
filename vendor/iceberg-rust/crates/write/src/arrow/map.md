<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# map.md — crates/write/src/arrow/

Arrow helpers that only the writers and the crates above them use. The conversions between Arrow and
Iceberg values are in [the reader](../../../read/src/arrow/map.md).

| File | What it does |
|---|---|
| `record_batch_projector.rs` | batch projection onto the read schema |
| `record_batch_partition_splitter.rs` | split batches by partition value |
| `partition_value_calculator.rs` | partition values from data batches; `canonical_nan_batch` / `canonical_nan_array` rewrite every NaN of a FLOAT/DOUBLE leaf (nested leaves and map values, not map keys) to Spark's canonical bits, applied to every partition value here and to Parquet/ORC data in `../writer/file_writer/any_writer.rs` (NAN-WRITE-CANONICAL-1) |
| `nan_val_cnt_visitor.rs` | NaN / null-count metric collection; the batch-as-struct view uses `try_new_with_length` with the batch's row count, so a zero-column batch views as a zero-field struct of the batch length instead of panicking; any other construction failure maps to an `Error` |

- **Up:** [crate](../../map.md) · **Related:** [writer](../writer/map.md)
