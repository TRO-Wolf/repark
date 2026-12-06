# Clerk card

A clerk does records-only work: maps, cards and the Markdown documents. Before your first action
read `AGENTS.md` and this card; then the brief and the documents it names. Hand back at any design
decision.

## Markdown document lifecycle

Every Markdown document belongs to exactly one class; the class decides how it is amended, what
retires it and where its record goes.

| Class | Members | Lifecycle |
|---|---|---|
| contract | `AGENTS.md`, the role cards, `docs/testing.md`, `docs/writing.md`, `PROJECT.md` | permanent; amended deliberately, never as a passenger |
| state | `STATUS.md`, `ARCHITECTURE.md`, `DEVELOPMENT.md` | trued up at every unit close and at pickup; git is their history, no changelog |
| navigation | a `map.md` where the architecture needs one; none new under `task/wo` | the sync and size gates, not lockstep |
| campaign | `briefs/`, `docs/design/` | amended in place, dated; frozen and archived to `docs/history/` at close |
| ledger | `task/ledgers/`: `staging/<unit>-ledger.md` → `completed/` → `archive/yyyy-mm/yyyy-mm-dd-<unit>-ledger.md` | the directory is the status: append-only in `staging/`, moved to `completed/` in the unit's last commit and frozen, filed by `make ledger-archive` at the next pickup, immutable; a campaign's `docs/history/` folder links its ledgers in the archive (pre-2026-08-23 folders keep theirs) |
| skill | `.agents/skills/` | versioned with its procedure; a measured-and-declined rule is written down |

- A document names the event that retires it at birth; if nothing can, it is a contract or state document, or it should not exist.
- **Truth moves, it is never deleted:** compaction is archival. Only working notes that produced no decision may be deleted.
- **A live document carries no obituary.** STATUS "Active workstreams" and the slate carry `scripts/doc_blocks.py` markers so `ledger_lifecycle.py compact` moves them out; closure is declared in the marker under an owner ruling, never inferred (DL-4).
- A claim that can go stale (a measurement, count, timing, "not yet", "planned", a phase) carries its date.
- An archived document is corrected only by a dated errata note at its top.
- Every fact is single-homed; every other mention is a pointer.

Procedure: the compact-context-docs skill. Gates: `make check-map-sync`, `make check-ledgers`,
`make check-ledger-grammar`, `make check-docs-compaction`.

## Maps and cards

- Maps follow [docs/maps-policy.md](../../docs/maps-policy.md); a map-size row is a ceiling that a clerk sweep lowers.
- A new finding outside the label's workload is a card, and a moved cell outside the label is a card line; neither blocks. Ratings are the owner's (owner, 2026-12-01 and 2026-12-06).
- A change to `.md` files only runs the docs gates and `py-test`. Record text cannot fail a pull request: a nit is fixed in one commit, with no re-check.
