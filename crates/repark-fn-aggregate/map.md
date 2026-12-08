# repark-fn-aggregate: the declarations of Spark's aggregate and window functions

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
| `src/offset.rs` | The `lag` and `lead` rule: the offset's type and literal checks, the fourth argument, the result's nullability. |
| `src/table.rs` | The aggregate and window functions. |
| `src/rules.rs` | Named rules: `sum`, `avg`, statistics, `first` and `last`, `lag` and `lead`, `max_by` and `min_by`, `median`, `ntile`, and the rest; `not_yet` is here: `ntile` and `lag` refuse a foldable non-literal bucket count or string offset by name as not yet. |
