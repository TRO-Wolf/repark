# map — `repark.spark.dataframe`

## Layout

The Spark DataFrame facade. It builds lazy native plans and exposes Spark-compatible
actions, joins, grouping, exports, UDF bridges and writers. Engine computation stays
in Rust; Python callbacks run only where the API accepts user UDFs and receive Arrow
batches. One row per area; every module links its files. The pre-condensation
record is
[history copy](../../../../../../docs/history/map-ratchet-1/python-repark-src-repark-spark-dataframe-map-2026-11-20.md).

| area | files | charter |
|---|---|---|
| core | [core.py](core.py), [__init__.py](__init__.py) | DataFrame methods, plan glue, re-exports; `schema` sends an unmatched logical key to `column_fields._logical_key_type` (MAKE-DT-INTERVAL-OVERFLOW-1) |
| transforms | [colregex.py](colregex.py), [replace_expr.py](replace_expr.py), [sampling.py](sampling.py), [statistics.py](statistics.py), [actions_export.py](actions_export.py), [rows_export.py](rows_export.py), [display.py](display.py), [explain.py](explain.py) | transforms, stats, display, explain, exports; `sampling.py` spells Spark's `* EXCEPT (…)`, since the Spark door refuses `* EXCLUDE (…)` (SPARK-DOOR-OVER-ACCEPT-SYNTAX-1); `sample` and `randomSplit` order their rows by every column `ASC NULLS FIRST` themselves |
| notebook | [notebook_html.py](notebook_html.py) | HTML table bodies for notebook display, called from the notebook path in [display.py](display.py) |
| joins | [joins_columns.py](joins_columns.py), [join_attr_tokens.py](join_attr_tokens.py), [cogroup.py](cogroup.py), [grouped_arrow.py](grouped_arrow.py), [grouped_pivot.py](grouped_pivot.py), [grouped_udf.py](grouped_udf.py), [subquery.py](subquery.py) | joins, grouping, pivot, cogroup, subquery; `join_attr_tokens._rewrite_attr_tokens_local` scans via `filter_quote._iter_spark_sql_spans` and inserts a newline before `)` when `--` comments appear (FILTER-STRING-ESCAPED-QUOTE-1, 2026-11-24); **WR2 (2026-12-17):** `GroupedData._agg_via_sql_group` (cube, rollup, groupingSets) writes each key with an explicit, quoted output name — the one the frame's own `select` gives the same Column (`_projection_name`, else `spark_display_part()`); when two names collide, a name is empty, or a key is a dotted nested-field reference, it keeps the unnamed key text. |
| plans | [plan_collapse.py](plan_collapse.py), [plan_introspect.py](plan_introspect.py), [frame_nodes.py](frame_nodes.py), [unemitted_ids.py](unemitted_ids.py), [repartition_ops.py](repartition_ops.py), [streaming_batch.py](streaming_batch.py), [polars_cells.py](polars_cells.py) | plan rewrites, introspection, frame nodes |
| session | [eager.py](eager.py), [cache_handle.py](cache_handle.py) | eager materialization, cache-view ownership; the table-level mark (`_note_table_level`, `_aliased`) that `_bind_lazy` passes to the lazy cache, and `_held_by_table_fill`, which keeps C-009's snapshot-token drop off a lazily held table-level frame (#1394 delta 2); each `CacheViewHandle` counts itself in `_native.note_cache_view` (+1 when built, -1 when released; `clearCache()` also releases collected handles and a stopped session's, as Spark keeps a collected frame's cache), the process-wide count the INSERT-OVERWRITE-CONST-CAST-1 guard reads (delta 2) |
| udf | [udf_bridge.py](udf_bridge.py), [udf_projection.py](udf_projection.py), [udf_schema.py](udf_schema.py), [udf_window_projection.py](udf_window_projection.py), [export_errors.py](export_errors.py) | UDF callbacks, projections, error mapping |
| writers | [writer_readwriter.py](writer_readwriter.py), [writer_layout.py](writer_layout.py), [writer_save.py](writer_save.py), [writer_schema.py](writer_schema.py), [writer_text.py](writer_text.py), [writer_s3.py](writer_s3.py) | writers, layouts, text and S3 paths; both plain path writers call `writer_layout._refuse_dynamic_path_overwrite` first (PLAIN-DYNAMIC-OVERWRITE-GUARD-1); a partitioned Parquet/CSV/JSON path write registers its view through `_native.hive_partition_frame` and respells the staging directories with `_spell_partition_dirs` before the move, so a NULL or empty partition lands in `__HIVE_DEFAULT_PARTITION__` under Spark's escaping (PARTITIONBY-NULL-WRITE-1); a local append validates only `writer_layout._visible_part_files`, the files Spark's listing reads (FILE-EXTENSION-FILTER-1) |
| surface | [surface_a.py](surface_a.py), [surface_b.py](surface_b.py), [io_declared.py](io_declared.py) | extra surface, declared IO |

Rules for new files: a new module joins the row of its area; a new area is a new row.

**ICE-HELD-FRAME-SNAPSHOT-1 unit 1b (2026-12-02), [../writer_replan.py](../writer_replan.py)** (outside this package, whose export set `test_dfcore_1_exports` pins). Spark 4.1.2 re-plans a **bare** frame
(`spark.table`, `read.table` with or without travel options, `spark.sql` of a text whose statement is `SELECT`, `VALUES`
or `TABLE`, by `_statement`: strings and comments masked, a `WITH` list skipped by depth; nothing after it) at each
`DataFrameWriterV2` action and at `mergeInto`, under the live session but with the ANSI mode it was parsed under. The
owner's ruling (2026-11-20, 2026-11-23, 2026-12-01 A8: no workload reaches a shape) makes it a loud refusal, not a fix.
`_note_source` keeps, in a weak map, the kind, the user's own name or text, the travel options, the hold-time
`spark.sql.ansi.enabled`, for a text through the registered-UDF rewrite the registry entries it calls, and for a
frame a `CACHE TABLE` serves that frame's lineage plan. Any
DataFrame operation makes a new object without a source; `localCheckpoint` (it returns its receiver) calls `_forget`.
`refuse_replanned_frame(frame, matching)` runs from `DataFrameWriterV2._existing_table_ref` (`named`) and
`_run_ctas` (`ordered`), both through `writer_layout`, and from `MergeIntoWriter.merge` (`merge`). It re-plans the
source (a `table` source through `_resolve_table_identity` and `SELECT *`, with no cache bookkeeping) under the
hold-time ANSI, restored after; the re-plan's own error is raised as it is (Spark's class: a dropped view or
namespace, a column `caseSensitive` no longer resolves). A registered UDF that is neither the same function nor one
with the same code, constants, names, defaults and closure, or a native `held_replan_difference` reason, raises
`[UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN]` (SQLSTATE `0A000`); otherwise main's write runs unchanged. A UDF text whose
functions match is re-planned too (delta 1, A2): the rewrite materialises its input into a `MemTable`, which matches
by schema and rows (A4). RePark's planning gave the same output types and nullability under
both ANSI modes in every shape probed, so carrying the hold-time ANSI changes no measured answer; it follows Spark's
parse-time rule. **Delta 1, A1:** a cached
or persisted frame compares its lineage plan, not the cache scan. **Delta 2 (owner 2026-12-03):** no cache
exception; a re-plan that differs refuses, cached or not, where Spark may serve its cache (card
HELD-FRAME-CACHE-SERVE-1). Measured: the work order's unit 1b delta 2 record.

## Purpose

Python builds plans; Python never touches rows. Region modules may import helpers
from [core.py](core.py); `core.py` binds them before importing region classes.
Under CAP-1, `core.py` carries an exact exception row in `scripts/check_lib_py.py`.

## I want to...

| ...do this | go to |
|---|---|
| Call a DataFrame method or trace plan glue | the `core` row |
| Transform, sample, describe or show a frame | the `transforms` row |
| Join, group, pivot or cogroup | the `joins` row |
| Rewrite or inspect a plan | the `plans` row |
| Cache or eagerly materialize | the `session` row |
| Bridge a UDF or map an export error | the `udf` row |
| Write a frame out | the `writers` row |
| Read the pre-condensation record | the history copy under Layout |
| Run the suite | `make py-test-facade` |

## Pointers

- Up: [../map.md](../map.md)
- Rust engine contracts: [../../../../../../crates/repark-core/src/map.md](../../../../../../crates/repark-core/src/map.md)
- Facade tests: [../../../../tests/map.md](../../../../tests/map.md)
- Facade design: [../../../../../../docs/design/python-facade.md](../../../../../../docs/design/python-facade.md)
- Pre-condensation record: [history copy](../../../../../../docs/history/map-ratchet-1/python-repark-src-repark-spark-dataframe-map-2026-11-20.md)

## Debug

| Symptom | First check |
|---|---|
| Import failure | the re-export block in [core.py](core.py) and the package `__init__.py` |
| Circular import | region modules import from [core.py](core.py) only; `core.py` binds them first |
| Identity or display regression | stamped attribute ids, engine-name overlays, `_spawn` paths |
| Scratch-view failure | facade-owned views are home-qualified; engine-owned scratch registration has its own lifecycle |

First checks: `make py-test-facade`. Escalate to: [../map.md](../map.md).
