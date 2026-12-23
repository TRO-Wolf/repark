# map — repark-core/src/pre_execute

## Purpose

File-backed tests for the shared pre-execute belt (`../pre_execute.rs`): the ONE choke point
every door's planned statement passes through before it executes (Z-2 / Z-3); and `setop_all.rs`,
the multiset set-operation rewrite and the `MINUS ALL` spelling.

## Contents

- `tests.rs` — the belt's sequencing contract: `plan` does not execute (with the
  `SessionContext::sql` contrast that shows the eager path publishing a `SELECT … INTO` sink),
  `run` = plan → guard → execute, and `guard` is a no-op outside its scope
  (`#[cfg(test)] mod tests;` in `../pre_execute.rs`).
  **Exception round (2026-10-15, ruling 90(a); walk extended 2026-10-15, rulings 99 (c) and 110):**
  `guard_refuses_an_update_whose_set_value_is_a_scalar_subquery` plans `UPDATE`s over two
  `MemTable`s (a direct scalar subquery under `WHERE true`, an `IN` list, no `WHERE`, a
  subquery with its own `WHERE`, nested parentheses beside a second assignment, a cast inside
  the subquery, `arrow_cast` of a subquery, `1 + (SELECT …)`, `(SELECT …) + 1`, `-(SELECT …)`,
  `abs((SELECT …))`, `CASE … THEN (SELECT …) END`, `COALESCE((SELECT …), 0)`, and a
  `named_struct` built around a subquery) and holds `guard` to the refusal text;
  `guard_passes_an_update_whose_set_value_has_no_scalar_subquery` holds it silent for a
  literal, an expression of the column, a subquery in the `WHERE` only, and `arrow_cast` of
  the column. The walk is `Expr::contains_scalar_subquery` over the whole assigned expression.
  **SCALAR-SUBQUERY-EMPTY-NULL-1 (2026-11-23):** `execute_wraps_empty_scalar_subquery_in_prepare_and_create_view`
  pins `PreExecute::execute`'s off-list wrap of `Statement::Prepare` and `DdlStatement::CreateView`
  inputs before DataFusion's bare optimizer and `apply_type_coercion`.
- `setop_all.rs` — **SQL-SETOP-ALL-MULTISET-1 (2026-11-23, owner ruling 2026-11-22; it retires
  SQL-SETOP-ALL-REFUSE-1):** `MultisetSetOperations` (`setop_all_multiset`), the analyzer rule
  `insert_multiset_set_operations` seats right after `struct_setop_names` (every core session and the
  `F.expr` context). DataFusion plans `INTERSECT ALL` / `EXCEPT ALL` as a left-semi / left-anti join
  with null-safe keys on every column and no left `DISTINCT`; the rule finds that shape
  (`multiset_join`, the signature `struct_setop.rs` and `decimal_float_widen.rs` read) and replaces it
  with Spark's own rewrite: each side projected to its coerced keys and a count tag, a `UNION ALL`, an
  aggregate of the per-side counts, and `range(0, copies)` (the smaller count, or left minus right
  floored at zero) under an `Unnest`, with no filter, under a projection that keeps the join's
  schema; `range` builds one list of `copies` per key, so allocation is O(max copies per key).
  Delta 2: a top-level `DataType::Null` output column emits `lit(ScalarValue::Null)` (matching the
  distinct twin's `Null` schema instead of failing to cast back); any non-lossless cast back from
  coerced key type to output type (`is_lossless_round_trip`) refuses loudly during analysis with
  `DataFusionError::Plan` naming `SETOP-MIXED-TYPE-COERCION-1` (before any write). The distinct forms
  and joins written as joins do not match. `minus_all_as_except_all` (re-exported at the crate root)
  uses `sqlparser` (`DatabricksDialect`) to respell only `SetExpr::SetOperation { Minus, All }`
  positions as `EXCEPT` (preserving comments and spacing, leaving identifiers, aliases, literals and
  unparsable SQL untouched), on the Spark door only (the Databricks parser); the native door refuses
  `MINUS ALL` as it refuses `MINUS` (owner ruling: Trino, then DuckDB, then refuse). Delta 3:
  `resolve_ddl_dml_fallback` also accepts `VALUES`, `TABLE`, and any depth-0 `(` trailing query
  suffix (such as `BY NAME (SELECT …)`), and `SparkDialect` runs `minus_all_as_except_all` after
  Spark normalizers (`canonicalize_verbatim`, `time_travel`, `rewrite_sql_for_execute`,
  `strip_schema_evolution`) across statements, view bodies, `filter` strings, and `F.expr`; non-owning
  dialects still run it at `ReparkSession::sql_with_write_options_inner`. The distinct `MINUS` is
  untouched (SQL-MINUS-REFUSE-1).
- [setop_all/](setop_all/map.md) — its tests.
- `group_by_modifier.rs` — **GROUP-BY-MODIFIER-DROP-1 (2026-12-17, unit WR1):** the
  `WITH ROLLUP` / `WITH CUBE` rewrite: `regroup_sql(sql, dialect)` edits only the GROUP BY list
  tokens, turns the modifier into `ROLLUP ((...))` / `CUBE ((...))` at every depth, checks the
  edit against `regroup_statement` where the text parses and refuses on a mismatch, and refuses
  other shapes (two modifiers, `WITH TOTALS`, `GROUP BY ALL` with a modifier, a modifier over
  ROLLUP, CUBE, GROUPING SETS or `()`, a parenthesised list, the Hive grouping-sets form) with
  `is refused` text before planning; `regroup_session_sql` uses the session dialect and
  `regroup_expr` rewrites subqueries of one parsed expression. `regroup_parsed` rewrites a parsed
  plain statement, the statement inside `EXPLAIN`, or the `COPY TO` query source
  (`PreExecute::regroup_parsed`), returning any refusal; an integer-literal key under a modifier
  (`1`, `(1)`, `-2`) is a refused `Shape::Position` (via `is_position` / `is_position_span`).
  **WR2 (2026-12-17):** a position key (bare or parenthesised integer literal) under
  `WITH ROLLUP` / `WITH CUBE`, or as an element of `ROLLUP (...)`, `CUBE (...)` or
  `GROUPING SETS (...)`, is replaced by its select item without the alias, in the text
  edit and in the parsed form; `verify` compares the two and refuses a substitution in
  text that does not parse. Refused before planning (`Shape::Position`): zero, negative,
  out of range, at or after a star, an integer-literal item, an item holding an aggregate
  or a window call outside a subquery, and `spark.sql.groupByOrdinal=false`.
  `Rules::of(state)` carries the setting and the aggregate registry to `regroup_sql`,
  `regroup_statement`, `regroup_expr` and `regroup_parsed`.
  The setting lives in the extension `GroupByOrdinal`
  (`GROUP_BY_ORDINAL_KEY`, `set_group_by_ordinal`, `parse_group_by_ordinal`).
  Removed: `is_position`, `is_position_span`.
  **HS1 (2026-12-18):** `Rules` gains `grouping_id`, set by
  `Rules::scanned`; the grouping-sets arm of `regroup_group_by` and the
  `listed_sets` branch of `next_edit` call into `hive_sets`.
  **CONT2 (2026-12-19):** `Shape::Mixed` is new; `next_edit` ends in `mixed_lists::edit`, and
  `Regroup::pre_visit_query` runs `mixed_lists::regroup` after `regroup_body`; `construct_open`
  moved to `group_by_modifier/mixed_lists.rs`.
- `group_by_modifier/options.rs` holds `spark.sql.groupByOrdinal` and `spark.sql.groupByAliases`
  session extension options.
- `group_by_modifier/inputs.rs` qualifies physical keys before accepting a name that
  could be a SELECT alias. It checks joined and qualified names against the input plan.
  Disabling aliases covers nested references, single keys and plain GROUP BY.
  `group_by_modifier/inputs/resolve.rs` compares all original keys before substitution.
  It refuses uncertain reorderings and negated inequalities whose grouping bits can
  differ even when their Boolean values match.
- `group_by_modifier/standard.rs` compares grouping keys in each SELECT after ordinal
  substitution. It checks both the input key and a possible alias binding,
  including when a second output alias masks a physical grouping column, and
  flattens associative/commutative chains and Spark function synonyms
  (`len`/`char_length`/`character_length`, `dateadd`, `round`, `left`,
  `substr`/`substring`) before flagging distinct spellings with a named planning
  error. Signatures never substitute for expressions in the executed plan.
- `group_by_modifier/tests.rs` and `group_by_modifier/tests/collisions.rs` — **GROUP-BY-MODIFIER-DROP-1 (2026-12-17, unit WR1):** its tests:
  the rewrite, every query depth, statements left unchanged, every refused shape, and the
  expression entry; the position cases (`an_integer_key_is_a_position_only_under_a_modifier`, with
  standard `ROLLUP (1)`, plain `GROUP BY 1` and expression keys left alone).
  **WR2 (2026-12-17):** `a_position_becomes_its_select_item_without_the_alias`,
  `a_position_the_rewrite_cannot_name_is_refused`,
  `a_position_in_a_subquery_of_an_expression_becomes_its_item`,
  `the_belt_plans_a_position_as_its_item_and_reads_the_session_setting`.
  **HS1 (2026-12-18):** the rewrite pins, each refusal arm, and the
  two sides tested alone (`sides`).
- `group_by_modifier/hive_sets.rs` — **HS1 (2026-12-18):** rewrites
  `GROUP BY <list> GROUPING SETS (<sets>)` to `GROUP BY GROUPING SETS
  (<sets'>)`, with the sets reordered so each key first appears in
  Spark's order (list keys in list order, then the one key only the
  sets name), because Spark numbers `grouping_id` by the list.
  `regroup` is the parsed side and `edit` the text side; `verify` in
  `group_by_modifier.rs` compares the two. `arrange` matches the keys
  and places the sets. It refuses, as `Shape::Listed`: a list key in
  no set (`Unset`), two or more set-only keys (`SetOnly`), no order
  while the statement uses `grouping_id` (`Unordered`), two keys over
  the same columns or a column beside an expression reducing to it
  (`Alike`), and a key naming a select alias (`Alias`).
  **CONT2 (2026-12-19):** its `grouping_id` test is the function `calls`, and `counts`, `plain`,
  `Key`, `key_of`, `aliases`, `span_aliases`, `span_key`, `arrange`, `plain_span` and `spelled` are
  `pub(super)` so that `mixed_lists.rs` can use them.
- `group_by_modifier/mixed_lists.rs` — **GROUPING-ID-CUBE-ROLLUP-ORDER-1 (2026-12-19, unit CONT2):**
  in a query block that calls `grouping_id` (a `grouping_id(...)` call or a read of the column
  `grouping__id` in that block or its ORDER BY, not in a nested query; an alias, a table alias, a
  CTE name, a column, a struct field, a string or a comment spelled so does not count), a GROUP BY
  list of two or more items that holds a ROLLUP, CUBE or GROUPING SETS becomes one `GROUPING SETS
  (...)`. `regrouped` takes the cross product of the items; `hive_sets::arrange` orders the sets so
  that the keys first appear in written order. The parsed side is `regroup`, the text side is
  `edit`, and `verify` checks one against the other. The text side's `block_calls` asks the parsed
  statement (`called_blocks`) and keeps the word rule only for text that does not parse. Refusals
  are `Shape::Mixed` with the enum `Mixed`: `Unordered` (no order exists), `Alias` (a key names a
  select-list alias), `Alike` (two spellings of one key) and `Unread` (a nested construct, a tuple,
  an empty set inside ROLLUP or CUBE, a cube wider than 12 keys or more than 4096 sets). A block
  that does not call `grouping_id` is not touched.
- `group_by_modifier/mixed_lists/tests.rs` — **GROUPING-ID-CUBE-ROLLUP-ORDER-1 (2026-12-19, unit CONT2):**
  the rewrite's outputs for two and three items, positions, expression keys and repeated sets;
  block scoping; HAVING, ORDER BY, INSERT and MERGE; each `Mixed` refusal; a word that only spells
  `grouping_id` leaves the block alone.
- `table_sample.rs` — **TABLESAMPLE-DROP-1 (2026-12-18, unit CONT1):** refuses every
  `TABLESAMPLE` clause (and sqlparser's `SAMPLE`) on a table or a derived table, at the
  four facade calls in `pre_execute.rs`: `PreExecute::plan` (native door),
  `PreExecute::regroup_sql` (Spark-door text and view bodies), `regroup_expr`
  (DataFrame expression strings) and `regroup_parsed` (`F.expr` and the INSERT
  OVERWRITE validation plan). It runs before the GROUP BY rewrite; text that does not
  parse is refused when a `TABLESAMPLE` keyword token opens a parenthesis. DataFusion
  54.1 `SqlToRel::create_relation` drops the sample in silence, so the refusal names
  the clause (owner approved 2026-12-18); `DataFrame.sample` does not reach it.
- `table_sample/tests.rs` — **TABLESAMPLE-DROP-1 (2026-12-18, unit CONT1):** the seat
  pins: each dialect, each facade call, text that does not parse, and the controls
  that must keep answering.
- `in_list_scalar.rs` — **IN-LIST-SCALAR-SUBQUERY-ROWS-1 (2026-12-19, unit CONT2):** `e IN ((q))`
  and `e NOT IN ((q))`, a one-element list whose element is a parenthesised query, are rewritten to
  `e = (q)` and `e <> (q)`, Spark's scalar-subquery reading (sqlparser reads the form as an IN
  subquery). The text side is `rewrite_sql`, a token edit checked against the parsed rewrite
  `rewrite_statement`; `rewrite_session_sql` serves the native door, `rewrite_expr` the expression
  strings and `rewrite_parsed` parsed statements; `refuse_fragment` serves DataFrame expression
  fragments. It refuses (`Refusal`): a correlated element, an unaliased select item that holds the
  list (except the top select of an INSERT source), an outer-join condition, a MERGE condition or
  action, a DataFrame expression fragment, and every form when `spark.sql.ansi.enabled` is false
  (`Refusal::AnsiOff`), because with ANSI off Spark types the list by its IN-list rule and RePark
  cannot. `in_list_scalar::ansi(state)` reads the setting. A list of two or more elements is not
  this shape. Token spans arrive in source order. One forward pass converts character positions
  to byte offsets, including multibyte text, so long single-line lists cost linear time to locate.
- `in_list_scalar/tests.rs` — **IN-LIST-SCALAR-SUBQUERY-ROWS-1 (2026-12-19, unit CONT2):** the
  rewrite in each position and sign, nested parentheses, Unicode, CRLF, comments, refusals, ANSI off,
  and text the dialect cannot parse.

## Pointers

- Up: [../map.md](../map.md)
- The refusal the guard runs: `../sorted_view.rs`
  (`refuse_iceberg_create_of_tightened_ddl`, resolved-catalog gated).

## Debug

| Symptom | First check |
|---|---|
| A door still persists a tightened `CREATE VIEW` / `SELECT … INTO` | That door does not call `PreExecute::guard` on its planned statement — wire it to the belt, do not add a fourth private copy of the refuse. |
| A write happens before a refusal fires | The call site used `SessionContext::sql` (plans AND executes). Use `PreExecute::plan` → `guard` → `execute`. |
| A statement outside the tighten scope is refused | The guard gates on the RESOLVED catalog (`datafusion.catalog.default_catalog` / `default_schema`); check what the target name resolves to. |

First checks: `cargo test -p repark-core pre_execute`. Escalate to: [../map.md#debug](../map.md).
