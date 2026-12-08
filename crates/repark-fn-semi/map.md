# repark-fn-semi: the declarations of Spark's JSON, VARIANT, XML, CSV, URL and other semi-structured functions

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
| `src/table.rs` | URL, JSON, XML and CSV functions, the serializers and parsers, `json_tuple`, `schema_of_*`. |
| `src/ddl.rs` | The schema-string reader the parsers use: types, `struct<...>`, the `name TYPE, ...` list. |
