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
| `src/build.rs` | The entry builder and the signature helpers, trimmed to what this family uses; every declaration is built with the cautious flags: able to fail in both modes, not foldable, not null-intolerant. |
| `src/table.rs` | Date parts, date arithmetic, conversions, the `make_*` constructors. |
| `src/rules.rs` | Named rules: the defaults printed in refusals, `make_*_interval`, `make_interval`, `try_make_interval`, `make_timestamp*`, `convert_timezone`, and the rest; DTT1: `made` delegates under-6-argument calls to `made_from_date_time` (DATE-and-TIME forms). |
| `src/part.rs` | `date_part`, `datepart`, `extract`: all 38 Spark 4.1.2 field names, 12 canonical parts (`str::to_uppercase()`, matching `Locale.ROOT`); null-field folding over Null, String, Char or Varchar only; unknown, TIME-without-cells, unheld-interval and non-literal fields fall back by name (DTX1). |
| `src/time.rs` | The TIME functions: `hour`, `minute`, `second` over TIME, `time_diff`, `time_trunc`, `make_time`, `current_time`. |
