# map — task/ledgers/completed/

## Purpose
Ledgers of finished units, moved here by the unit's last commit
(`python3 scripts/ledger_lifecycle.py move task/ledgers/staging/<unit>-ledger.md completed`) and
frozen: `make check-ledgers` allows a link repair or a dated errata note at the top, nothing
else. The next pickup's `make ledger-archive` files everything here under
[../archive/](../archive/map.md) by the merge date.
A unit's pin binding is its `<unit>-pins.md` beside its ledger (one `C-NNN: <path>[::<name>], ...` line per clause, or `C-NNN: none (records)`), read by `scripts/check_ledger_grammar.py` rule B; it moves with its ledger and gets no row here.

## Contents
- [occ-disjoint-merge-flake-1-ledger.md](occ-disjoint-merge-flake-1-ledger.md) —
  **OCC-DISJOINT-MERGE-FLAKE-1 (2026-10-18), READING:** why eight concurrent disjoint
  MERGEs sometimes commit two. The commit path cannot land two MERGEs on one base (C-001,
  with `path:line`). The storm commits 1 of 8 in every natural replay here (C-002). A second
  winner is a MERGE that loaded its base after the first commit, shown by timestamps and the
  v3 deletion-vector rewrite (C-003). Live Spark splits the same way (C-004). The doors differ
  only before the MERGE starts (C-005). The pin's tolerance is OPEN for the owner (C-006).
  `risk_tier: standard`. Branch `fix/occ-disjoint-merge-flake-1`.


## Pointers
- Up: [../map.md](../map.md)
- Policy: [../../../AGENTS.md](../../../AGENTS.md) "Markdown document lifecycle"
