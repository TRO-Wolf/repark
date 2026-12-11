# repark-fn-numeric: the declarations of Spark's numeric, bitwise, random, conditional and null-handling functions

**Ring 5 (execution) of RePark's own engine.** Status: declarations only, engine units FN1 and SK2.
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
| `src/scale.rs` | `read_scale`, a rounding scale read as Spark's cast to INT reads it; `rounded`, Spark's `RoundBase.dataType` in 32-bit arithmetic; a foldable scale that is not a literal is refused by name as not yet. |
| `src/math.rs` | The one- and two-argument math table, `abs`, rounding (`round`, `bround`, `ceil`, `floor`). |
| `src/rules.rs` | Named rules for rounding, `hex`, `log`, `width_bucket`. |
| `src/common.rs` | `coalesce`, `greatest`, `least`, `if`, `nvl`, `nvl2`: the common-type rules. |
| `src/values.rs` | The rest of the numeric table: `bit_count`, `factorial`, shifts, `try_*`, `mod`, `pmod`, `rand`, `randn`, `uniform`. |
| `src/arith.rs` | `try_add`, `try_subtract`, `try_multiply`, `try_divide`, `try_mod`, `mod`, `pmod` over numbers and strings, with Spark's decimal precision rules; an `INT`, `BIGINT` or `SMALLINT` literal beside a decimal is sized by its digits; two `STRING` operands under ANSI are refused with `BINARY_OP_WRONG_TYPE` only when their types are equal (the same collation), and two of different collations answer `BINARY_OP_DIFF_TYPES`. |
| `src/random.rs` | `uniform`, the `rand` and `randn` seeds and foldability checks, `assert_true`. |
| `src/compare.rs` | The `equal_null` and `nanvl` rules. |
| `src/sketch.rs` | The rules of `kll_sketch_get_quantile_<t>` and `kll_sketch_get_rank_<t>` (six, one per function and type); the other nine KLL scalars are declared in `src/values.rs`. |
