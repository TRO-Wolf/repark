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
| `src/build.rs` | The entry builder and the signature helpers, trimmed to what this family uses. |
| `src/fails.rs` | `MEASURED`, the can-fail verdict per function, read from the executed edges (applied by `Entry::measured`). |
| `src/table.rs` | The array, map and struct table, the generators, the higher-order functions. |
| `src/rules.rs` | Named rules: `size`, `explode*`, `posexplode*`, lambdas, `array_contains`, `array_sort`, `arrays_overlap`, `array_union`, `map_contains_key`, `shuffle`, and the rest. |
| `src/create.rs` | `array`, `map`, `named_struct`, and the shared not-yet refusal. |
| `src/elements.rs` | Element rules: `array_append`, `array_position`, `slice`, `element_at`, `try_element_at`, `get`, `array_insert`, `array_join`. |
| `src/sequence.rs` | `sequence` over integers, dates and timestamps. |
