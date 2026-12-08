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
| `src/fails.rs` | `CANNOT_FAIL`, the functions declared unable to fail in both modes, each proven in `crates/repark-testkit/tests/fixtures/families/cannot-fail.md`; every other function is declared able to fail (applied by `Entry::measured`). |
| `src/props.rs` | `NOT_FOLDABLE` and `NULL_INTOLERANT`, the names Spark measures as not foldable over literals and as null-intolerant (`crates/repark-testkit/tests/fixtures/families/properties.tsv`); `Entry::declare` reads them. |
| `src/table.rs` | The string table: case, length, hashing, encoding, padding, trimming, regular expressions, `left`, `right`, `overlay`, `elt`, `concat_ws`, `randstr`, `decode`, and the rest of the table. |
| `src/rules.rs` | Named rules: collation checks, trim forms, `locate` (`position` is its alias), padding, `substring`, `decode`, `randstr`, `overlay`. |
| `src/joined.rs` | `concat_ws`, `elt`, `raise_error`, `aes_encrypt`, `aes_decrypt`. |
