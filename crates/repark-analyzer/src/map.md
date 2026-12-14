# repark-analyzer `src/`: the file that holds each part of the binder

Up: [../map.md](../map.md).

| File | Holds |
|---|---|
| `lib.rs` | the modules and the public names; unit FWG1 re-exports `AggregateFilterRefusal`, `CollationOrigin`, `OrderStyle`, `ShapedOrder`, `WithinGroupRefusal`, `WithinGroupRole`; DT round re-exports `EarlyCheck` |
| `analyze.rs` | `Inputs`, `ViewBodies`, `analyze` and the binder's state (`windows`, `lateral`, `expression`, `own_where`, `own_items`: the `WHERE` and select list of each side of a `LATERAL` subquery or subquery expression); nesting is refused by name (`Unsupported::Nesting`) from `Binder::enter`, `Binder::stacks` and `repark_plan_logical::nesting`; `changed` routes `DELETE`, `UPDATE` and `MERGE` to `change.rs` (`INSERT` and multi-insert stay `Unsupported::RowChange`); `stand_ins` holds the spans a retry binds as NULL, and a failed query or row change goes through `precedence.rs`; unit NAMES2: `check_plan`, the backstop after binding; `analyze_reached` binds with the stack budget `(reached + set-operation links) x (common table expressions + 1)` — one level per set-operation link — the nesting limit when a view body is present, inline at 64 or less (`analyze` keeps the nesting limit) Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `analyze/tests.rs` | the four budget rules for `analyze_reached`, the set-operation link rule added Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `reach.rs` | the structural check: `reach`; `first_unsupported` gives the first construct in walk order that falls back Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `relation.rs` | query, `FROM` and alias lists (`Selected`, reused by `sort.rs`); LATERAL VIEW/table functions to `generate.rs`, a LATERAL join to `lateral_join` (`lateral.rs`); `listed`/`source_where` set `reaching` for `own_items`/`own_where`; NAMES2: a TIME-column relation falls back with TIME off; QUAL1: `LongQualifier` refuses an over-order qualifier only under `long_qualifiers` `Refuse` |
| `derived.rs` | derived tables, common table expressions, column alias lists; `derived_entry` is also the scope entry of a `LATERAL` subquery's output |
| `inline.rs` | inline tables: `inline` and `inline_entry`; `limited` binds row counts; `foldable` and `may_fold` test an expression; a table holding a constructor binds only where Spark's early evaluation cannot fail, else falls back (IC1, INLINE-EARLY-EVAL-1); unit NAMES2: early-evaluated inline tables exempt from the TIME cast gate Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `setop.rs` | set operations Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `sort.rs` | binds `ORDER BY` and `SELECT DISTINCT` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `group.rs` | the grouped binder: GROUP BY and aggregate calls, a stand-in misplaced aggregate binds as NULL; `qualified` in `group/qualify.rs`; `group/sets.rs`, `group/grouping.rs`, `group/lateral.rs`; unit FWG1: clauses in `group/clauses.rs`, `regroup_window` regroups `AggregateCall.filter`/`order` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `group/sets.rs` | grouping sets (unit GS1): `Grouping::Sets`, `spark_grouping_id`; tests in `group/sets/tests.rs` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `group/grouping.rs` | grouping functions (unit GRP1): `Asks` on the binder, and `answer` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `group/qualify.rs` | `qualified` (a shape's columns printed with their qualifier), re-exported as `group::qualified`; its helper `qualifier_of`; unit FWG1: `qualified` walks `Shape::Filtered` and `Shape::WithinGroup` |
| `group/clauses.rs` | unit FWG1: `FILTER`/`WITHIN GROUP` on aggregate calls: `CallClauses`, `refuse_clause_on_non_aggregate`, `aggregate_bound`, `check_window_aggregate_filter`, `bind_aggregate_filter`, `check_aggregate_filter`, `check_within_group_count`, `bind_ordered_input`, `bind_mode`, `bind_order_keys`, `bind_plain_aggregate`; `within_group_collation` |
| `group/above.rs` | HAVING above an aggregate, and the `Above` scope that `sort.rs` also reads for ORDER BY: the lookup order (`above`), the lift of hidden columns into the projection (`lifted`, `lift`), HAVING's cast to BOOLEAN (`having`), the proposal of an unresolved column over an aggregate's output (`output_proposal`). `lifted` asks `metadata.rs` before the missing-aggregation refusal. |
| `group/lateral.rs` | the lateral column alias of a grouped select list: each item leaves a `Slot`; `lateral_read` reads an earlier alias after every other lookup (an input column wins); `chain` defines each placeholder in a projection above the aggregate, one per level of the chain, and `above` builds that projection |
| `group/canon.rs` | the canonical form of a bound expression (Spark's `Expression.canonicalized`) and the three verdicts SAME, UNSURE and DIFFERENT that a grouped query's matchers use; tests in `group/canon/tests.rs` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `join.rs` | joins INNER, LEFT, RIGHT, FULL, CROSS, LEFT SEMI, LEFT ANTI and comma form; USING and NATURAL; outer_only and own_where ON conditions Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `window.rs` | a call with OVER: window_called, window_ordered, window_fixed, window_function, keys, frame; window_clauses/window_flag checks; unit FWG1: `Called.filter` is `Option<&Expr>`, aggregate `FILTER` checked via `check_window_aggregate_filter` before `WindowRefusal::Filter` (`_LEGACY_ERROR_TEMP_1030`) Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `generate.rs` | generators: Generated, generated_call, generator_item, lateral_view, table_function, range, reads_a_column, hosted_subquery Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `lateral.rs` | a join marked LATERAL: lateral_join, lateral_subquery as DependentJoin, lateral_reach, lift_below, unordered_outer, lateral_arguments Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `subquery.rs` | binds scalar, IN and EXISTS subqueries; inner walks the FROM; lateral_inner; outer_refusal names the rest; entered saves the enclosing state Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `expr.rs` | the expression binder: `expr`; `column`, `path` and `step` bind names, paths and access steps; `lateral_alias` answers whether a name is a lateral alias Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `metadata.rs` | Iceberg metadata columns: the ids of the hidden columns, the scan reads added after each query block for the ones it references, and their fall-backs; unit FWG1: `grouping_sets` chains `definition.call.order` into the aggregate's read scan (rules: CONTRACT.md) |
| `change.rs` | row changes (unit A6): `Binder::delete`, `update` and `merge`; the target is a catalog table with a row identifier and the capability for the change, and its scan gains one `RowId` read; each `MERGE` clause sees what its kind may see; the names it falls back by Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `change/align.rs` | row-change assignments (unit A6): pairs aligned in table order, each value stored through `ChangeRules::store` as a store cast, with `null_check` where a nullable value meets a NOT NULL field; the faults `Multiple`, `Conflicting`, `Missing` and `Nested`; `SET *` and `INSERT *` match by name Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `between.rs` | `BETWEEN`, bound as `lower(v, a) AND upper(v, b)` |
| `call.rs` | lookup calls (`call_typed`); stand-ins as NULL; FWG1: `FILTER`/`WITHIN GROUP` to `group::aggregate`/`refuse_clause_on_non_aggregate`, `call_typed_with` `(function_name, spelled)`, `folds_later` covers non-foldable arguments, `collated` uses `collated_origins`; DTA1: `try_temporal` checked before `resolve` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `structure.rs` | the `struct(...)` call and the row constructor, bound as `named_struct` (`constructor`, `structure`); `arrays_zip` (`zipped`) Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `lambda.rs` | binds a call that holds a lambda (`Binder::lambdas`, `ExprKind::LambdaVariable`) Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `star.rs` | items and stars; qualified_columns, outer_star, in_expression, qualified_star_hidden; QUAL1: the `CANNOT_RESOLVE_STAR_EXPAND` list goes through `Precedence::star_columns` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `lookup.rs` | the walk of `order()` over the scope stack; a soft lookup turns an ambiguous match or failed field step into not found; a `Qualified` column answers only qualified interpretations; unit QUAL1: a scope holding a qualifier past `LongQualifiers::EveryLength { beyond }` looks up every written length, longest first, then bare, then hidden; other scopes keep `order()` |
| `scope.rs` | the scope stack; see the crate map's scope paragraph |
| `rules.rs` | AggregateRules, JoinRules, WindowRules, SubqueryRules, GeneratorRules, ChangeRules, Precedence; `TypeRules` and its types re-exported from `rules/types.rs`; FWG1 refusals, `collated_origins`; QUAL1: `LongQualifiers` (default `Refuse`), `Precedence::star_columns`; DT round: `Precedence::early_check`/`order_list_checked` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `rules/types.rs` | `TypeRules` and its types (`CastForm`, `Operand`, `Strength`, `Collating`, `Branches`): casts, `CASE`, element access, chained and spelled calls, collation, set columns; NAMES2 hooks `implicit_cast`, `check_call`, `allow_cast`, `allow_call`; DTA1 `try_temporal` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `precedence.rs` | which error wins: `winner`, `changed`, `called`, `span_of`; stand-in retry here; dialect order is its `Precedence` trait; NAMES2: `UNSUPPORTED_TIME_TYPE` rank; DT round: `reached` uses `early_check`/`order_list_checked` for a TIME cast/call over an unresolved column, else stands it in Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |
| `output.rs` | `Shape`: `Lambda { body, arity }`, `Variable`, `Outer`; FWG1: `Filtered`, `WithinGroup { .., collation }`, `has_within_group`, `expr_collation_origin`, `CollationOrigin` (`Default`/`Implicit`/`Indeterminate`/`Explicit`/`Conflict`, `merge`), `OrderStyle` (`Full`/`Direction`/`Inverted`), `ShapedOrder`; `Filtered` ignores `condition` in `written_strength`/`expr_collation_origin` |
| `prepass.rs` | the pre-pass; see below. `Written.time_travel` carries the clause so a loader asks for the version the binder will ask for. |
| `unsupported.rs` | the one fallback: the variant set from PartitionOrder to Correlated, with `ArgumentCount` (a name whose argument count no declaration takes); unit NAMES2: the reasons `TimeExpressionDisabled` and `TimeRelation` Rules: [CONTRACT.md](../CONTRACT.md#per-file-rules). |

**The pre-pass and loading.** `refers(statement)` lists relation names and function names in the order
written, each with its origin. The caller makes `connector_api::Reference`s, runs `Descriptions::requests`,
loads, adds; for each view found it parses the view's text into `ViewBodies` and repeats under
`Context::inside(view)` until nothing is new (the Spark dialect's grid test does exactly this).

**Inputs.** The relation lookup, its `Context`, the parsed `ViewBodies`, the function lookup, the dialect, the
settings snapshot, the session's variable names and the statement text (for positions); all borrowed, all data.

**Fallback.** `unsupported.rs`: `REPARK_NOT_SUPPORTED_YET` with the construct and the unit that removes it.
`reach.rs` reports the first construct in walk order before any name is bound; the binder reports what only
binding can see (a call the lookup does not hold or that needs a conversion, an output name that needs a
printing rule, a metadata column `metadata.rs` refuses, a lateral alias, a session variable, a view whose
columns need a cast, a qualifier longer than the order's longest qualifier step). A
later unit deletes a variant and the compiler lists every place that named it.

