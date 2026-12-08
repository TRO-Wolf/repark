# repark-fn-numeric: the declarations of Spark's numeric, bitwise, random, conditional and null-handling functions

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
| `src/math.rs` | The one- and two-argument math table, `abs`, rounding (`round`, `bround`, `ceil`, `floor`). |
| `src/rules.rs` | Named rules for rounding, `hex`, `log`, `width_bucket`. |
| `src/common.rs` | `coalesce`, `greatest`, `least`, `if`, `nvl`, `nvl2`: the common-type rules. |
| `src/values.rs` | The rest of the numeric table: `bit_count`, `factorial`, shifts, `try_*`, `mod`, `pmod`, `rand`, `randn`, `uniform`. |
| `src/arith.rs` | `try_add`, `try_subtract`, `try_multiply`, `try_divide`, `try_mod`, `mod`, `pmod` over numbers and strings, with Spark's decimal precision rules. |
| `src/random.rs` | `uniform`, the `rand` and `randn` seeds and foldability checks, `assert_true`. |
