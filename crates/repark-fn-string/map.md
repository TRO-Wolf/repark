# repark-fn-string: the declarations of Spark's string, binary, hashing, encoding and regular-expression functions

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
| `src/table.rs` | The string table: case, length, hashing, encoding, padding, trimming, regular expressions, `left`, `right`, `overlay`, `elt`, `concat_ws`, `randstr`, `decode`, and the rest of the table. |
| `src/rules.rs` | Named rules: collation checks, trim forms, `locate` and `position`, padding, `substring`, `decode`, `randstr`, `overlay`. |
| `src/joined.rs` | `concat_ws`, `elt`, `raise_error`, `aes_encrypt`, `aes_decrypt`. |
