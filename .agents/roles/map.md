# map — .agents/roles/

## Purpose

The four role cards. Each holds the rules its role follows that no gate checks, and the read path
for that role. With [../../AGENTS.md](../../AGENTS.md) they are the authoritative contract: an agent
reads AGENTS.md and its own card before its first action. Each card stays under 3,000 bytes
(`scripts/check_docs_compaction.py`).

## Contents

- [orchestrator.md](orchestrator.md) — lanes, merges and merge words, when to ask the owner, the delegated-agent standing rules, SEPMO.
- [builder.md](builder.md) — the standing contract for lane builders, change discipline.
- [verifier.md](verifier.md) — the attack grid and unseen set, measuring, what can and cannot fail a pull request.
- [clerk.md](clerk.md) — the Markdown document lifecycle, maps, cards.

## Sections moved out of AGENTS.md (2026-12-06)

| Old AGENTS.md section | Now |
|---|---|
| Delegated work; Delegated-agent standing rules; Process governance (SEPMO) | [orchestrator.md](orchestrator.md) |
| Change discipline; Working style and communication | [builder.md](builder.md) |
| Markdown document lifecycle | [clerk.md](clerk.md) |
| Write for the eventual reader | [../../docs/writing.md](../../docs/writing.md) |
| Verify before "done" (the roster); the mechanical structure gates' detail | [../../DEVELOPMENT.md](../../DEVELOPMENT.md) "Gate roster" |
| PyO3 build notes; Version-pin contract; Resource discipline | [../../DEVELOPMENT.md](../../DEVELOPMENT.md), same headings |
| Explicitly out of scope; Upstream contribution policy | [../../PROJECT.md](../../PROJECT.md), same headings |

## Pointers

- Up: [../map.md](../map.md)
- Contract and precedence: [../../AGENTS.md](../../AGENTS.md)
