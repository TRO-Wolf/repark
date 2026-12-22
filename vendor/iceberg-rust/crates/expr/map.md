# map.md — crates/expr (`repark-iceberg-expr`)

Everything that walks a predicate: projections, manifest, metrics and page evaluators, residuals and
aggregates. See [the visitors map](src/visitors/map.md).

- The predicate types and binding: [crates/format/src/expr](../format/src/expr/map.md).
- Consumers: scan planning, conflict checks and the readers in `crates/iceberg`.
- Layers: [split plan](../../docs/split-plan.md).
