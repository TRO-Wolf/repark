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
| `src/build.rs` | The entry builder and the signature helpers, trimmed to what this family uses; every declaration is built with the cautious flags: able to fail in both modes, not foldable, not null-intolerant. |
| `src/table.rs` | The string table: case, length, hashing, encoding, padding, trimming, regular expressions, `left`, `right`, `overlay`, `elt`, `concat_ws`, `randstr`, `decode`, and the rest of the table. |
| `src/rules.rs` | Named rules: collation checks, trim forms, `locate` (`position` is its alias), padding, `substring`, `decode`, `randstr`, `overlay`; `startswith`, `endswith` and `contains` over two `BINARY` arguments keep them uncast and are nullable. |
| `src/joined.rs` | `concat_ws`, `elt`, `raise_error`, `aes_encrypt`, `aes_decrypt`; `mask_rule` (foldable one-character replacements; `NON_FOLDABLE_INPUT`; a replacement of other than one character is `INPUT_SIZE_NOT_ONE`; a foldable replacement that is not a literal is refused by name as not yet). |
