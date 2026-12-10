# repark-fn-nested: the declarations of Spark's array, map and struct functions, their generators and the higher-order functions

**Ring 5 (execution) of RePark's own engine.** Status: declarations only, engine unit FN1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md).

## Files

| Path | Holds |
|---|---|
| `Cargo.toml` | Depends on `repark-error`, `repark-function-api` and `repark-types` only; workspace lints. |
| `CONTRACT.md` | The crate's contract: the one job, what must always hold, what it may depend on, the exit tests. |
| `src/lib.rs` | Crate attributes, the modules, `declarations()`. |
| `src/build.rs` | The entry builder and the signature helpers, trimmed to what this family uses; every declaration is built with the cautious flags: able to fail in both modes, not foldable, not null-intolerant. |
| `src/order.rs` | `orderable` (Spark's `RowOrdering.isOrderable`), `unordered` and `ordered`, `map_key`, `literal_collated`: the ordering and map-key checks, and a literal's collation through a container. |
| `src/table.rs` | The array, map and struct table, the generators, the higher-order functions. |
| `src/rules.rs` | Named rules: `size`, `explode*`, `posexplode*`, lambdas, `array_contains`, `array_sort`, `arrays_overlap`, `array_union`, `map_contains_key`, `shuffle`, and the rest. `element_variables` gives one variable (the element) unless the lambda has two parameters, then the element and a non-null INT index; `element_only_variables` (exists, forall) always one; both refuse a first argument that is not an array. `filter_rule` and `predicate_rule` refuse a body that is not BOOLEAN or NULL with `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`. |
| `src/create.rs` | `array`, `map`, `named_struct`, and the shared not-yet refusal. |
| `src/elements.rs` | Element rules: `array_append`, `array_position`, `slice`, `element_at`, `try_element_at`, `get`, `array_insert`, `array_join`; `array_append`, `array_prepend` and `array_insert` type their result nullable at every depth (Spark's `asNullable`). |
| `src/sequence.rs` | `sequence` over integers, dates and timestamps. |
