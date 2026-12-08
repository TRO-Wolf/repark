# repark-fn-cast: the declarations of Spark's conversion functions and the `try_` and `to_` families that are casts by another name, and the type functions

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
| `src/fails.rs` | `CANNOT_FAIL`, the functions declared unable to fail in both modes, each proven in `crates/repark-testkit/tests/fixtures/families/cannot-fail.md`; every other function is declared able to fail (applied by `Entry::measured`). |
| `src/props.rs` | `NOT_FOLDABLE` and `NULL_INTOLERANT`, the names Spark measures as not foldable over literals and as null-intolerant (`crates/repark-testkit/tests/fixtures/families/properties.tsv`); `Entry::declare` reads them. |
| `src/table.rs` | Casts by type name, `typeof`, the `to_*` and `try_to_*` conversions. |
| `src/rules.rs` | Conversion rules: `to_timestamp*`, `to_date`, `to_time`, `to_binary`, and the rest. |
| `src/named.rs` | The measured legality table of casts by type name, and its rule. |
| `src/number.rs` | `to_number` and `try_to_number`, with the number-format reader. |
