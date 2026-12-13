# repark-fn-nested: the declarations of Spark's array, map and struct functions, their generators and the higher-order functions

**Ring 5 (execution) of RePark's own engine.** Status: the declarations of the array, map and struct functions, their generators, the higher-order functions and `approx_top_k_estimate`, as the Files table below lists them (engine units FN1, LAM2, GEN2, STR1 and SK2).
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md).

## Files

| Path | Holds |
|---|---|
| `Cargo.toml` | Depends on `repark-error`, `repark-function-api` and `repark-types` only; workspace lints. |
| `CONTRACT.md` | The crate's contract: the one job, what must always hold, what it may depend on, the exit tests. |
| `src/lib.rs` | Crate attributes, the modules, `declarations()`. |
| `src/build.rs` | The entry builder and signature helpers, trimmed to what this family uses; the cautious flags (able to fail in both modes, not null-intolerant) and the one `foldable` switch (unit IC1). Rules: [CONTRACT.md](CONTRACT.md). |
| `src/order.rs` | `orderable` (Spark's `RowOrdering.isOrderable`), `unordered` and `ordered`, `map_key`, `literal_collated`: the ordering and map-key checks, and a literal's collation through a container. |
| `src/table.rs` | The array, map and struct table, the generators, the higher-order functions: `aggregate` and `reduce` (3 or 4 arguments), `zip_with`, `map_filter`, `transform_values`, `transform_keys`, `map_zip_with` with their `variables`; `array_sort` declares `comparator_variables`. `array`, `map` and `named_struct` declare foldable (unit IC1). |
| `src/rules.rs` | Named rules: `size`, `explode*`, `posexplode*`, lambdas, `array_contains`, `array_sort`, `arrays_overlap`, `array_union`, `map_contains_key`, `shuffle`, and the rest. `element_variables` gives one variable (the element) unless the lambda has two parameters, then the element and a non-null INT index; `element_only_variables` (exists, forall) always one; both refuse a first argument that is not an array. `filter_rule` and `predicate_rule` refuse a body that is not BOOLEAN or NULL with `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`. `array_sort_rule` hands a call with a comparator to `higher::comparator_rule`. |
| `src/create.rs` | `array`, `map`, `named_struct`, `arrays_zip`, and the shared not-yet refusal. |
| `src/elements.rs` | Element rules: `array_append`, `array_position`, `slice`, `element_at`, `try_element_at`, `get`, `array_insert`, `array_join`; `array_append`, `array_prepend` and `array_insert` type their result nullable at every depth (Spark's `asNullable`). |
| `src/sequence.rs` | `sequence` over integers, dates and timestamps. |
| `src/higher.rs` | the higher-order functions after `transform`, `filter`, `exists`, `forall`, as Spark binds them (`higherOrderFunctions.scala` `bindInternal`, cells `lambdas.rows.tsv` G, Z, M, S). `aggregate_variables`: merge `(acc, x)` with acc of the start type and always nullable, x the element with the array's containsNull; finish `(acc)`. `aggregate_rule`: the merge type must equal the start type up to nullability and field names (`equals_structurally`), else `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` with paramIndex third; a NULL merge body over a typed start falls back by name; without a finish the result is the start type and nullable, with one the finish type, nullable when the array or the finish is. `zip_with_variables`: both elements nullable (the shorter array is padded with NULL); `zip_with_rule`: array of the body type, nullable when either array is. `entry_variables` (map_filter, transform_values, transform_keys): key not null, value with the map's valueContainsNull. `map_filter_rule`: body BOOLEAN or NULL else UNEXPECTED_INPUT_TYPE second; the map's type. `transform_values_rule`: map of the key and the body. `transform_keys_rule`: map of the body and the value; a key holding a map is refused (`DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE`). `map_zip_with_variables`: key not null, both values nullable. `map_zip_with_variables` and `map_zip_with_rule` take the key as the wider common type of both maps' keys when they are equal up to nullability; otherwise the call falls back by name. `comparator_*`: array_sort's comparator takes two elements with the array's containsNull; a body other than INT falls back by name; the result is the array's type. |
| `src/generate.rs` | The generator rules of `stack`, `inline` and `inline_outer` (`stack_rule`, `inline_rule`, `inline_outer_rule`). Rules: [CONTRACT.md](CONTRACT.md). |
| `src/sketch.rs` | The rule of the sketch scalar `approx_top_k_estimate`; its declaration is in `src/table.rs`. Rules: [CONTRACT.md](CONTRACT.md). |
