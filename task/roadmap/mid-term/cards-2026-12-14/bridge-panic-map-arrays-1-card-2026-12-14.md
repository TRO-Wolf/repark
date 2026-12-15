# BRIDGE-PANIC-MAP-ARRAYS-1 — a map of arrays in a `UNION ALL` chain panics inside DataFusion

**Rating: not rated.** Shadow only; no user sees it.

**Date:** 2026-12-14. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** BERR1's independent check (finding F3) and recheck.

## Finding

Twelve plans moved from a map error to `a panic in the bridge` once BERR1 let the map call plan: 9 facade, 1 grid
(grid statement `a3.k2403`; also grid 7530) and 2 corpus (41178, 59183).

- Site: arrow-data 58.4.2 `src/transform/mod.rs:422` (`Arrays with inconsistent types passed to
  MutableArrayData`), reached from datafusion-functions-nested 54.1.0 `make_array.rs:218` while the
  `simplify_expressions` rule folds constants.
- The check proved the panic is contained. The shadow catches it, and nothing reaches stderr, with or without
  `RUST_BACKTRACE`. Rows and exit code are unchanged, and no state is left behind. The release profile unwinds, and
  today's route does not panic on the same statements.

## Next

- A minimal repro for DataFusion upstream.
- The bridge may type the `make_array` arguments the way today's route does, so the arrays agree before folding.

Up: [map.md](map.md).
