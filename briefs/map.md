# map — briefs/

## Purpose

These records preserve campaign scope and earlier decisions.
[Current work](../STATUS.md) and [milestone criteria](../ROADMAP.md) take precedence
over historical sequencing or assignments in a brief.

## Contents

- [long-horizon-programs-2026-12-22.md](long-horizon-programs-2026-12-22.md) — seven programs beside the milestones, the owner's decisions of 22 December 2026 and what is still open.

- [next-sequence.md](next-sequence.md) — points to STATUS. The [archived queue](../docs/history/delivery-2026-12-18.md) followed the **FNP-15/16** merge.

- [example-backfill.md](example-backfill.md) — the **v0.7 example backfill** campaign slate:
  batches by family and their acceptance criteria. Charters live in
  `task/ledgers/staging/ex-<n>-*`; the shared scoreboard is `docs/examples/backlog.txt`.
- [spark-function-parity.md](spark-function-parity.md) — the **Spark function parity** slate
  (2026-08-20, delivery amended 2026-08-28): one coherent PR per remaining unit or coupled pair
  closes the `pyspark.sql.functions` gap while moving the semantics behind every name out of
  Python into Rust.
  Covers testing, sequencing, the per-unit
  execution contract, and the unit notes that are easy to get wrong (do not alias Spark
  `transform`/`filter` onto the arity-deficient DataFusion kernels; do not set the dialect
  session-wide; DataFusion's `to_char` is a false friend). Executes the design in
  [../docs/design/spark-function-parity.md](../docs/design/spark-function-parity.md); gated by
  [../task/fnp-0-charter-ledger.md](../task/ledgers/staging/fnp-0-charter-ledger.md), which passed
  12/12 at kickoff.
- [v2-engine-hardening.md](v2-engine-hardening.md) — the **V2 Engine Hardening** slate
  (2026-08-10, running): the campaign's per-unit definitions and acceptance gates — H-1's four
  correctness units (the divergence registry, session timezone, the time-travel view leak, the
  `$`-metadata ruling), H-2's parity deepening with the ranked gap list it clears, H-3's
  performance instrument, baseline and spill matrix, H-4's evidence-only optimization rules, and
  H-5's verification close. Executes the design in
  [../docs/design/v2-engine-hardening.md](../docs/design/v2-engine-hardening.md). The first slate
  since the port whose units change engine code, so the testing contract is restated as binding
  and every unit declares its verification panel. **Amended in flight** (2026-08-10, H-1d's fix
  pass): H-1b's edit list presupposed a registry row H-1d's own admission rule forbade it to write
  (an issue with no disposition and no pin gets no row), so that line now tells H-1b to *create*
  the row if the re-port leaves a residual difference — the conflict and its resolution are
  recorded in [../docs/history/hardening-h1/h1d-ledger.md](../docs/history/hardening-h1/h1d-ledger.md).
  **Amended again 2026-08-12 (L-1):** the G5 seed-table cell's "temporal RANGE is rejected
  outright" is dated-corrected (untested, not rejected; real defect was the unit-less offset
  envelope, #62). A brief is amended in place, dated and traceable, never silently rewritten.
  **Amended 2026-08-31 (DFP-1):** records the owner-directed preserve-null Unnest plan reduction
  and keeps optimizer traversal, struct extraction, and a Cartesian multi-list operator behind
  H-3/H-4 evidence.

## I want to... → go to

| I want to... | go to |
|---|---|
| Find current work | [STATUS.md](../STATUS.md#now) |
| Review the earlier hardening decisions | [Design](../docs/design/v2-engine-hardening.md) |
| Read the port briefs (phases 0–3) | [../docs/history/port-v2/README.md](../docs/history/port-v2/README.md) |
| See the port phases those briefs executed against | [../docs/port/PLAN.md](../docs/port/PLAN.md) |
| Read the Front-Door campaign's slate, design and retrospective | [../docs/history/frontdoor/README.md](../docs/history/frontdoor/README.md) |
| Read the Iceberg maintenance-wave slate and design | [../docs/history/iceberg-maintenance-wave/README.md](../docs/history/iceberg-maintenance-wave/README.md) |
| Read the settled designs the port phases implemented | [../docs/design/map.md](../docs/design/map.md) |

## Pointers

- Up: [../map.md](../map.md)
- Keep account identifiers, credentials, session data and local paths outside the repository.
