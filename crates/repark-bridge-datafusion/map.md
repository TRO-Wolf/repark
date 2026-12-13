# repark-bridge-datafusion: the temporary hand-over from our analyzer to DataFusion

**Beside the rings (support, temporary) of RePark's own engine.** Status: skeleton (engine unit F0). First
code: unit B1, after the probes of unit A0. The layout of record is
[docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their exit tests are in
[docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.
