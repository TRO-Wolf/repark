# repark-fn-datetime: the declarations of Spark's date, timestamp, time and interval functions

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
| `src/table.rs` | Date parts, date arithmetic, conversions, the `make_*` constructors. |
| `src/rules.rs` | Named rules: the defaults printed in refusals, `make_*_interval`, `make_interval`, `try_make_interval`, `make_timestamp*`, `convert_timezone`, and the rest. |
| `src/part.rs` | `date_part`, `datepart`, the `extract` fields. |
| `src/time.rs` | The TIME functions: `hour`, `minute`, `second` over TIME, `time_diff`, `time_trunc`, `make_time`, `current_time`. |
