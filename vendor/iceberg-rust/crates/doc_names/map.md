# map.md — crates/doc_names (`repark-iceberg-doc-names`)

Only for documentation tests. The examples in `crates/io` and `crates/format` say `use iceberg::…`. Those
crates have this one as a dev-dependency under the name `iceberg`.

- With the `format` feature it has the modules of the format crate. Without it, only `io`, so the I/O
  crate can be tested without building the format crate.
- It is not a layer. No crate depends on it outside tests, and RePark never builds it.
- Reason: [split plan](../../docs/split-plan.md#tests-documentation-tests-and-fixtures).
