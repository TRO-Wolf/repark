# map — docs/engine/

## Purpose

The direction and the layout of RePark's own query engine, built side by side with the DataFusion engine that
ships, with no DataFusion dependency at the end (owner, 2026-12-06). Each engine crate's contract is its own
`crates/<name>/CONTRACT.md`. These documents cover interactions across crates.

## Contents

- [architecture.md](architecture.md) — the layout of record: the plans and how a column is named in each, the
  rings with every crate's one job (the F0 crates, function families and planned components), the twelve rules with
  the gate that holds each and whether it exists after F0, single process and distributed as one design, and
  the migration order S0 to S8.
- [build-plan.md](build-plan.md) — S0 to S2 component tests, switch criteria, stop rules and later stages.
- [Runtime architecture](../../ARCHITECTURE.md#the-engine-being-built) — how the shadow path participates today.
- [bridge-baseline.tsv](bridge-baseline.tsv) — the bridge's counted rows, measured at PHYS1's head and
  re-measured at D-NEST, D-FNNULL and SKO1 (now holding SKO1's numbers) on the facade suite, the grid and the corpus;
  they only fall, per [CONTRACT.md](../../crates/repark-bridge-datafusion/CONTRACT.md), "The baseline".
- [drift-step-0-2026-12-14.md](drift-step-0-2026-12-14.md) — counted grid drift put to Spark 4.1.2: on judged lines the bound plan matches Spark throughout, DataFusion never.

## Where the rules live

- Rings and edges: `scripts/check_crate_dag.py` (`ENGINE_RINGS`, `ALLOWED_EDGES`); prose here never restates
  them. `python3 scripts/check_crate_dag.py --engine-packages` prints the engine crates for cargo.
  `--engine-packages --bridge` and `--engine-packages --without-bridge` print CI's two
  engine-job sets (`make engine-* ENGINE_SET=bridge`/`without-bridge`).
- The four rule gates of unit F0 and what each does about string literals and `#[cfg(test)]` modules:
  [scripts/map.md](../../scripts/map.md).
- The engine CI job and the path filter: [.github/workflows/map.md](../../.github/workflows/map.md).

## Pointers

- Up: [../map.md](../map.md)
- The crates: [../../crates/map.md](../../crates/map.md)
