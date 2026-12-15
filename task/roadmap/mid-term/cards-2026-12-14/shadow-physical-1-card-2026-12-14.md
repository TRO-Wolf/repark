# SHADOW-PHYSICAL-1 — a plan the shadow records `bridged` can still fail to plan or run

**Rating: not rated.** The decision below is the owner's: recording a false `bridged` as an error lowers its rank.

**Date:** 2026-12-14. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** BERR1's third build round and its independent recheck, both on main's product at `8120f044e`.

## Finding

The shadow translates each bound `SELECT`, then has DataFusion analyze and optimize it. It never builds a physical
plan and never runs one. So a plan can be recorded `bridged` while DataFusion cannot plan it or run it.

- `SELECT sum(k) AS s FROM l` over an int column fails physical planning with `[return_type] SUM not supported for
  Int32`. The plan is `Aggregate: aggr=[[sum(#1) AS #3]]` over `Projection: #r0.k AS #1`: DataFusion's `sum`
  without the coercion today's route applies. Corpus statement 19819 is one.
- `SELECT avg(k) AS e FROM l` over an int column plans, but fails at execution with `AvgAccumulator for (Int32 -->
  Float64)`.

## Effect

- The bridged share (76.7 % of facade plans at B1b-2a) is overstated by a number of plans not yet measured.
- B1c compares rows for bridged statements, so it would meet these plans as failures.
- A check that stops at physical planning would still miss the `avg` shape; only running the plan finds it.

## Next

1. Measure how many `bridged` grid and corpus plans fail physical planning or execution, with a scratch probe like
   BERR1's check used.
2. Choose between a validity walk in the bridge that does no IO and building a physical plan in the shadow.
3. Bring the owner the count and the rank question before either is built.

Up: [map.md](map.md).
