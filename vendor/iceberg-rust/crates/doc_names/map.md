# map.md — crates/doc_names (`repark-iceberg-doc-names`)

Only for documentation tests. The examples in `crates/io`, `crates/format` and `crates/scan` say
`use iceberg::…`. Those crates have this one as a dev-dependency under the name `iceberg`.

- The features `format` and `scan` add the names that the examples of those crates use. Without them
  there is only `io`, so a crate can be tested without building the crates above it.
- `crates/write` and `crates/maintenance` use the facade `crates/iceberg` instead. Their examples need a
  catalog, a transaction and a writer together.
- It is not a layer. No crate depends on it outside tests, and RePark never builds it.
- Reason: [split plan](../../docs/split-plan.md#documentation-examples).
