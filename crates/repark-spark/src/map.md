# map — repark-spark/src

## Layout

Source for the Spark SQL door. `lib.rs` is the manifest; the router body lives in
`router.rs`. DDL, DML, reference, maintenance, metadata, time-travel and passthrough
handlers share the session and catalog seams. One row per area; every leaf and submap
links its files. The pre-condensation record is
[history copy](../../../docs/history/map-ratchet-1/crates-repark-spark-src-map-2026-11-20.md).

| area | files | charter |
|---|---|---|
| manifest | [lib.rs](lib.rs), [matrix.rs](matrix.rs) | crate manifest; the shipped-vs-absent surface matrix; `lib.rs` re-exports `note_cache_view`, the const-cast guard's process-wide cache count, for `repark-python` (INSERT-OVERWRITE-CONST-CAST-1 delta 2); also re-exports `engine_shadow` (B1b-1) |
| router | [router/map.md](router/map.md), [router.rs](router.rs), [spark_ast.rs](spark_ast.rs), [view_dispatch.rs](view_dispatch.rs), [write_door.rs](write_door.rs) | statement routing (runs `minus_all_as_except_all` post-normalizers), AST execution (`spark_ast.rs` runs `place_declared_file_order` on the parsed statement and `refuse_null_ordering_change` on the planned one), write-door tags |
| normalize | [normalize/map.md](normalize/map.md), [normalize.rs](normalize.rs) | parse normalization, DML valves |
| dialect | [dialect/map.md](dialect/map.md), [dialect.rs](dialect.rs) | session and executing-parse dialects |
| dml | [dml_target.rs](dml_target.rs), [update_cast.rs](update_cast.rs), [truncate.rs](truncate.rs), [ctas.rs](ctas.rs), [create_table.rs](create_table.rs), [append_with_options.rs](append_with_options.rs), [write_options.rs](write_options.rs) | DML targets, CTAS/CREATE, write options (`update_cast.rs` wraps user-written top-level `SET c = CAST(... AS int/decimal)` in `__repark_arrow_cast_operand__` only when the session installs `__repark_arrow_cast_operand__`, `spark_string_integral_cast`, and `spark_coercion_cast_mark`, leaving bare sessions untouched and uncast `update_to_plan` store casts on `StoreOverflowCast`; its store gate judges text into `DECIMAL` by `insert_gate::text_origin`, plans probes through `plan_statement_with_column_repair` (matching `spark.sql.caseSensitive`), refuses unresolved multi-part `SET` targets when aliased or when the leaf matches a table column (preserving unaliased missing-leaf residue R-16) and full hidden table prefixes in aliased `SET` values with `UNRESOLVED_COLUMN`, and reads aliased and qualified `SET`s, STORE-STRING-ASSIGN-1 `UPDATE` delta 1; when `incompatible_paired_store_message` returns `None`, falls back to `unnamed_update_message` so unnamed non-assignable sources such as intervals, arrays, and non-`STRING` `TIME` targets refuse `CANNOT_SAFELY_CAST` while `TIME` into `STRING` stores, round 3) |
| dialect | [dialect/map.md](dialect/map.md), [dialect.rs](dialect.rs) | session and executing-parse dialects (`owns_minus_all_rewrite = true`) |
| dml | [dml_target.rs](dml_target.rs), [update_cast.rs](update_cast.rs), [truncate.rs](truncate.rs), [ctas.rs](ctas.rs), [create_table.rs](create_table.rs), [append_with_options.rs](append_with_options.rs), [write_options.rs](write_options.rs) | DML targets, CTAS/CREATE, write options |
| insert | [insert_by_name/map.md](insert_by_name/map.md), [insert_overwrite/map.md](insert_overwrite/map.md), [insert_by_name.rs](insert_by_name.rs), [insert_overwrite.rs](insert_overwrite.rs), [insert_arity.rs](insert_arity.rs), [insert_timestamp_ns.rs](insert_timestamp_ns.rs), [insert_values_source.rs](insert_values_source.rs) | BY NAME, OVERWRITE (its cast walk judges the string casts' UDFs, `__repark_string_to_date__` included), arity, timestamp-ns inserts; `insert_values_source.rs` plans a non-overwrite `INSERT INTO` whose source holds a `VALUES` from the source alone, so every `VALUES` keeps its own cell types as Spark's inline table does, then builds `insert_to_plan`'s conform projection and `Dml` (STORE-STRING-ASSIGN-1, VALUES-POSITION-CAST-1); it keeps the planner's target typing when a `VALUES` cell is not a constant (a literal, a typed literal including the door's `TIMESTAMP_NTZ` literal function, a signed or parenthesised constant, a `CAST` of a constant, `NULL`), a multi-row `VALUES` column holds constants of two kinds (`NULL` aside: a typed literal or `CAST` by its type, a plain literal by its token kind), or the source does not plan alone (G1: DataFusion types a `CASE`/`nvl`/`coalesce` mixing text with another type as text where Spark promotes the text, and a multi-row `VALUES` whose nested or zoned rows disagree plans or executes unlike Spark), a `DEFAULT` marker sits in a `VALUES` (G2), the target or a conform expression does not resolve, or a text source column lands in a `DOUBLE`/`FLOAT` column (G3: the insert store gate keeps its place after `spark_float_stringify`, so such a cell keeps main's answer; the `DOUBLE`/`FLOAT` text gate is its own unit under STORE-STRING-ASSIGN-1), or a `UNION`'s arms differ in a column's type (G4); delta 1 also keeps it for a timestamp constant in a session built `TIMESTAMP_NTZ` (G1-ntz, decided in `takes_seat` from the planning state before the door's `VALUES` cell marker runs), a `CAST` of a timestamp constant to a non-timestamp type (G1), a nested column fed by a non-nested source (G3) and a `VALUES` under `INTERSECT`/`EXCEPT`/`MINUS` (G5); delta 2 widens G3 to a nested column whose leaf types (by position, struct field names alike) are not the source's, G4 to look through nested unions and `NULL`-typed arms to every leaf arm (an arm it cannot see through counts as differing), and G5 to any `INTERSECT`/`EXCEPT`/`MINUS` in a source holding a `VALUES` (so a `VALUES` reached through a CTE, a chain of CTEs, an alias or a subquery declines); part 2 narrows G1: a lone non-constant cell takes the seat when `values_typed_alone` finds every value it is built from (a literal, a `CAST` to a non-nested type, the NTZ literal; `NULL` aside; a `CAST` to a nested type is judged by the values inside it) of the cell's own DataFusion type, so no implicit coercion decides a type Spark's inline table types otherwise; a `nullif` (Spark cannot evaluate it in an inline table), a non-constant cell beside another non-`NULL` row, one whose text names a date or a time (`rows_unlike`'s `dt`: `DATE`, `TIME`, `NOW`, `TODAY`; delta 1 of part 2 widened it from `TIMESTAMP`: RePark cannot see a run-time `timestampType`, so a date- or time-typed cell keeps main's plan whatever the target) and any non-constant cell in a session built `TIMESTAMP_NTZ` (G1-ntz) keep main's plan; seat C: a text column into `FLOAT`/`DOUBLE` takes the seat, whatever G1/G4 say, when `insert_gate::text_origin` proves the text, so `InsertTextStore` refuses it `CANNOT_SAFELY_CAST` as Spark does; a text it cannot prove keeps G3 |
| merge | [merge/map.md](merge/map.md), [merge_fragments/map.md](merge_fragments/map.md), [merge.rs](merge.rs), [merge_fragments.rs](merge_fragments.rs) | MERGE lowering, fragments, star sentinel; `merge.rs` refuses a MERGE condition holding the EXISTS-OVER-AGGREGATE-1 family before any write |
| call | [call/map.md](call/map.md), [call.rs](call.rs), [call_args.rs](call_args.rs) | maintenance CALL procedures |
| refs | [ref_ddl/map.md](ref_ddl/map.md), [namespace_ddl/map.md](namespace_ddl/map.md), [ref_ddl.rs](ref_ddl.rs), [namespace_ddl.rs](namespace_ddl.rs), [wap.rs](wap.rs), [write_to_branch.rs](write_to_branch.rs) | branch/tag DDL, namespaces, WAP and branch writes |
| views | [view_ddl/map.md](view_ddl/map.md), [describe_show/map.md](describe_show/map.md), [describe_show.rs](describe_show.rs), [describe_column.rs](describe_column.rs), [show_create.rs](show_create.rs), [show_table_extended.rs](show_table_extended.rs), [table_props_ddl.rs](table_props_ddl.rs), [table_props_view.rs](table_props_view.rs), [use_ddl.rs](use_ddl.rs), [local_fs_ddl.rs](local_fs_ddl.rs) | views, DESCRIBE/SHOW display, USE, table properties; `describe_column.rs` (advancing by `char::len_utf8`) and `show_table_extended.rs` follow Spark backslash/raw/backtick quote rules (FILTER-STRING-ESCAPED-QUOTE-1, 2026-11-24) |
| alter | [alter.rs](alter.rs), [alter_column_type.rs](alter_column_type.rs), [alter_write_order.rs](alter_write_order.rs), [column_move.rs](column_move.rs), [nested_column_ddl.rs](nested_column_ddl.rs), [replace_columns.rs](replace_columns.rs), [replace_partition_field.rs](replace_partition_field.rs), [catalog_ops.rs](catalog_ops.rs) | ALTER TABLE, column moves, catalog ops |
| literals | [spark_literals/map.md](spark_literals/map.md), [type_table/map.md](type_table/map.md), [void_type/map.md](void_type/map.md), [keyword_lower/map.md](keyword_lower/map.md), [spark_literals.rs](spark_literals.rs), [spark_literal_typing.rs](spark_literal_typing.rs), [spark_tree_string.rs](spark_tree_string.rs), [spark_typed.rs](spark_typed.rs), [spark_type_names.rs](spark_type_names.rs), [keyword_lower.rs](keyword_lower.rs), [bare_nullary.rs](bare_nullary.rs), [bare_unit.rs](bare_unit.rs), [type_table.rs](type_table.rs), [void_type.rs](void_type.rs), [uuid_cast.rs](uuid_cast.rs), [cast_gate.rs](cast_gate.rs) | literals, type names, keyword lowering, casts; `uuid_cast.rs` skips Spark backslash escapes, raw strings, backticks, and nested `/* */` comments (FILTER-STRING-ESCAPED-QUOTE-1, 2026-11-24); `type_table` names and types `Duration(µs)` as `interval day to second` in `arrow_name_at_depth` and `spark_type_from_arrow`, and back in `arrow_type_from_spark` (MAKE-DT-INTERVAL-OVERFLOW-1, 2026-11-25) |
| strings | [spark_rewrites/map.md](spark_rewrites/map.md), [collation.rs](collation.rs), [sort_order_parse.rs](sort_order_parse.rs) | string rewrites, collation, sort parse; `collation.rs` follows Spark backslash/raw/backtick/nested-comment boundaries and terminates `SELECT ({sql}\n)` before `)` (FILTER-STRING-ESCAPED-QUOTE-1, 2026-11-24) |
| time | [time_travel/map.md](time_travel/map.md), [time_travel.rs](time_travel.rs), [time_window.rs](time_window.rs), [window_range.rs](window_range.rs) | time travel, window frames; `time_travel.rs` and `wap.rs` record each static provider's table UUID and snapshot through `repark_core::time_travel::note_pin` (ICE-HELD-FRAME-SNAPSHOT-1 1b) |
| values | [values_marker/map.md](values_marker/map.md), [values_marker.rs](values_marker.rs) | VALUES markers |
| extension | [extension/map.md](extension/map.md), [extension.rs](extension.rs), [format_version.rs](format_version.rs), [metadata_tables.rs](metadata_tables.rs) | session extension (pre-coercion Spark analyzer rules incl. `spark_extract_date_part`; installs `with_partition_column_type_inference` and `with_partition_pruning_ansi` for PARQUET-PARTITION-DISCOVERY-1; `drops_empty_input_sets()` is `true`, GSET-EMPTY-1; seats `repark_insert_text_store` before `spark_timestamp_unit_widen`, STRING-CAST-SILENT-1; installs the engine shadow setting), NULL placement (`extension.rs` `apply_spark_null_ordering` sets the session's `nulls_min` option; `refuse_null_ordering_change` applies a planned `SET`/`RESET` to a copy of the options and refuses it by name unless NULL stays `nulls_min`; `place_declared_file_order` keeps DataFusion's placement for a `CREATE EXTERNAL TABLE … WITH ORDER`), format versions, metadata tables |
| tests | [map.md](../tests/unit/map.md) | lib-root unit battery, by production module |

Rules for new files: a new leaf joins the row of its area; a new area is a new row
with its submap.

GROUP-BY-MODIFIER-DROP-1 (2026-12-17, unit WR1): the Spark door rewrites a
`WITH ROLLUP` / `WITH CUBE` GROUP BY modifier in three places, the first two through
`normalize::regrouped`: `router.rs` `execute_on_old_route` right after
`canonicalize_verbatim`, `view_ddl/read.rs` `prepare_view_body_sql_with` for view bodies, and
`values_marker.rs` `plan_marked_sql` and `plan_marked_fragment` through
`PreExecute::regroup_parsed` (the `F.expr` path).

WR2 (2026-12-17): `spark_literal_typing.rs` `rewrite_plan` has a grouping-set arm.
When an Aggregate groups by one `ROLLUP`, `CUBE` or `GROUPING SETS` expression,
`narrow_grouping_set` narrows each element and keeps its old name with an alias
inside the set; the set itself is never aliased. Every other expression takes
`narrow_keeping_name`. Before, `GROUP BY ROLLUP (k % 2)` failed with
`spark_integral_literal`. `normalize::regrouped(ctx, sql)` now reads the session
state (the setting and the aggregates); `extension.rs` reads
`spark.sql.groupByOrdinal` from the builder config.

`normalize::regrouped` checks input columns on an alias collision. The router,
stored views and extracted CTAS queries await it before execution.
`ctas.rs` checks the extracted query with `normalize::regrouped` before resolving
a create or replace location. This catches grouping collisions even when Spark DDL
around the query prevented an earlier parse of the full statement.

Empty staged CTAS writes an append snapshot. Failed queries clean up only
new, empty local warehouse directories before publication. Spark MERGE
passes its empty-write policy to the Iceberg executor.

CONT1 (2026-12-18): in `ctas.rs` (DML-CORRELATED-NOT-IN-NULL-KEY-1 and
NOT-IN-SUBQUERY-DISJUNCT-1), `refuse_not_in_subquery_before_create` runs after the
existence checks and before any location is resolved; when the query text holds
`not` and a second `select`, it plans the query and runs the session optimizer
once, returning a refusal naming one of the two cards there, so a refused CREATE
TABLE AS SELECT leaves no table and no directory; any other planning error is
left to the existing path. In `merge_fragments.rs` (SUBQUERY-SOURCE-COLUMN-CASE-1),
in a case-sensitive session a parenthesised MERGE source is planned once, as the
write path will plan it, and a captured name is refused (`refuse_captured_source`);
in a case-insensitive session `fold_query_text` corrects it.
In `merge_fragments.rs`, `refuse_qualifier_capture` checks a MERGE source query
for the nested-path capture first (DML-NESTED-TARGET-PATH-CAPTURE-1).

SIMP1-NEG (2026-12-19): in `spark_typed.rs`, `spark_display` names
`__repark_spark_int_negate__(x)` as `-x`, as it names `Expr::Negative`, so
`SparkProjectionDisplay` keeps the column name of an unaliased `selectExpr`
item.
CONT2 (2026-12-19): in `normalize.rs`, `regrouped` hands `PreExecute::regroup_sql`
a MERGE with `WITH SCHEMA EVOLUTION` taken out and the star forms spelled, so the
text rules of the containment units read it; before, such a MERGE did not parse at
that seat and the rules skipped it. When no rule changes the statement, the
original text goes on unchanged. In `values_marker.rs`, `plan_marked_fragment`
calls `PreExecute::regroup_fragment`, which refuses a DataFrame expression
fragment that holds `e IN ((q))`.

## Purpose

The Spark SQL door over DataFusion and the owned Iceberg fork. The MoR valve
predicate is owned by `repark_iceberg::write`. End-to-end pins live in
[map.md](../tests/unit/map.md); what this door ships is [matrix.rs](matrix.rs).

## I want to...

| ...do this | go to |
|---|---|
| Trace statement routing or a refusal | the `router` row |
| Pin a MERGE behavior | the `merge` row |
| Pin an INSERT OVERWRITE or BY NAME behavior | the `insert` row |
| Pin a branch, tag, namespace or WAP behavior | the `refs` row |
| Pin a maintenance CALL | the `call` row |
| Pin a CTAS or CREATE behavior | the `dml` row |
| Pin an ALTER or column-move behavior | the `alter` row |
| Pin a temp-view, DESCRIBE or SHOW behavior | the `views` row |
| Pin a literal, type-name or cast behavior | the `literals` row |
| Pin a time-travel or window-frame behavior | the `time` row |
| Pin a router behavior end to end | the `tests` row |
| See what this door ships vs deliberately does not | [matrix.rs](matrix.rs) |
| Read the pre-condensation record | the history copy under Layout |
| Run the suite | `cargo test -p repark-spark` |

## Pointers

- Up: [../map.md](../map.md)
- Unit battery: [map.md](../tests/unit/map.md)
- Surface matrix: [matrix.rs](matrix.rs)
- Pre-condensation record: [history copy](../../../docs/history/map-ratchet-1/crates-repark-spark-src-map-2026-11-20.md)

## Debug

| Symptom | First check |
|---|---|
| Statement unexpectedly passes to DataFusion | [router.rs](router.rs) arm order; `normalize::parse_single_normalized` returned `None` |
| A DML guard on a router arm is fail-open | attach it inside `spark_ast::execute_passthrough`: the router parses with `DatabricksDialect` while the executor re-parses with the session dialect |
| A `DELETE` on a `TIMESTAMP_NTZ` column matches L plus the session zone's offset | `spark_ast::try_execute_identity_dml` must see the `WHERE` with its NTZ casts lowered (`keyword_lower::delete_with_ntz_casts_lowered`, NTZ-DELETE-ZONE-SHIFT-1): the identity path re-plans that text through raw `ctx.sql`, where a native NTZ cast reads as Spark's zoned `TIMESTAMP` cast |
| A `DELETE`/`UPDATE` with a subquery `WHERE` was refused | by design (G3-E8): `normalize::refuse_dml_subquery_predicate` over-refuses on purpose |
| `RANGE` window wider/narrower than Spark | [window_range.rs](window_range.rs): bare numbers over datetime keys are months, refused or restated |
| A `__repark_tt_*` name appeared in `SHOW TABLES` | from either SQL door it is a LEAK; from the reader-options path it is the DOCUMENTED RESIDUAL |
| `matrix::matrix_maps_every_surface` RED | a surface ID joined `repark_common::surfaces::ALL` with no `Tested`/`DeliberatelyAbsent` row in [matrix.rs](matrix.rs) |

First checks: `cargo test -p repark-spark <module>::`. Escalate to: [../map.md#debug](../map.md).
