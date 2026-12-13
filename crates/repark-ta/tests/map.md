# map — repark-ta/tests

CC-3 (2026-08-30): comments condensed to one line; banners removed; truncated comments rewritten as complete sentences (D-001).

## Purpose

The crate's integration gates: bit-exactness against C TA-Lib (goldens) and the crate-wide
argument contract. Tolerance comparisons are deliberately absent from the golden gate; if a
golden fails, the kernel drifted (or the oracle moved), never "close enough".

## Contents

- [it/](it/map.md) — the crate's one integration binary (`--test it`) and its module rows.
- [goldens/](goldens/map.md) — the recorded fixtures + `manifest.json` (checked in; ~1.5 MB);
  [goldens/prefix/](goldens/prefix/map.md) holds the TA-CHAIN-1 prefix goldens with their own
  manifest.

## Pointers

- Up: [../map.md](../map.md)
- Recorder: `python/repark-parity/record_ta_goldens.py` (PEP-723 script; asserts BOTH oracle
  versions — bundled C TA-Lib 0.4.0 and `polars-talib` 0.1.5; atomic temp+rename writes).

## Debug

A golden failure prints the series name, row index, and both bit patterns. Match the series
name to its param set in `goldens.rs`, then follow the playbook in [../map.md#debug](../map.md).

**Stale-fixture-path footgun (fixed):** `goldens_dir()` resolves the fixtures from the RUNTIME
`CARGO_MANIFEST_DIR` (cargo sets it in the test process), not the compile-time `env!`. A shared
`target/` can hand a `cargo test` in worktree B a test binary compiled in worktree A; the old
`env!` baked A's path in, so all goldens failed hunting a (possibly deleted) worktree's fixtures.
`goldens_dir_resolves_from_the_runtime_manifest_dir` pins the resolution AND the cargo-runtime-var
assumption. If goldens ever fail with a path pointing at a foreign/removed worktree, this is why —
`touch crates/repark-ta/tests/it/goldens.rs` to force a recompile as a last resort.
