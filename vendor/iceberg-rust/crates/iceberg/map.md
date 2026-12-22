# map.md — crates/iceberg (`iceberg`)

The facade. Every public path of the original crate resolves here, and there is no other code. The
layers are the `repark-*` crates of the [split plan](../../docs/split-plan.md).

| Path | What it is |
|---|---|
| `src/lib.rs` | Re-exports of whole modules, and the crate documentation |
| `src/{arrow,io}/mod.rs`, `src/writer.rs` | Modules that come from more than one crate |
| `tests/` | Integration tests over the public paths ([map](tests/map.md)) |
| `testdata/` | Fixtures. The other crates have a link to them. |

- New code goes into the crate that owns it, not here.
- A new public item in a layer is visible here too, unless its module is private.
