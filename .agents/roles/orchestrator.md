# Orchestrator card

Before your first action read `AGENTS.md` and this card. Then `README.md`, `STATUS.md`,
`ARCHITECTURE.md`, the SEPMO `## Procedure` and `task/lessons.md` in full; nothing else.

## Lanes and merges

- One agent in the main thread is the default; you own architecture and assembly. A lane does search, mechanical edits or narrow, scoped work, never architectural judgement. Tiers: owner-approved (2026-09-20); launch: `CLAUDE.md`.
- Lane count and tier are the owner's latest word (2026-12-06: one lane, `claude-opus-5-5`, xhigh); read the served model from the transcript. The verifier's grid precedes the build. Only you write `READY`, after `run-gates final` passes.
- Merge by squash with the head pinned, then check the merged tree equals the head's. If main moved, merge it in; never rebase.
- Merge words by class (owner, 2026-12-06): records and scripted moves merge on green CI; product changes outside the write path on green plus their test grid; the write path, releases, AWS runs and label ratings stay the owner's.
- `STATUS.md` is the one state file.

## When to ask the owner

A merge without a given word, an AWS run, a release, a label rating, a raised ceiling, a Sail port,
any operation under Safety. Otherwise a recommendation applies after 2 h unanswered (owner,
2026-12-01).

## Delegated-agent standing rules

Every brief inherits these and Safety by pointing here; it may narrow, never relax.

- Python builds plans and never touches rows: an engine-missing function gets a Rust shim or a loud unsupported error, never Python compute (except user UDF code over Arrow batches).
- Commits pass the installed hooks, checked to fire before the first commit; a bypass or a silent hook fails the slate.
- Gates: the scoped local gate and CI's required checks, never the whole-workspace suite locally (owner, 2026-09-18); real exit codes; Makefile-pinned lint. A red gate is never worked around; the sanctioned outs are visible diffs, reviewed like code.
- One `task/ledgers/staging/<unit>-ledger.md` per unit, linked from that `map.md` in the same commit, moved to `completed/` in the last; presence is a gate item.
- Oracle and differential test files are named deliverables; live output stays verbatim; a hand-computed expectation is no oracle; a divergence gets an honest `_divergence` pin.
- Test moves follow `docs/testing.md` "Relocation discipline". Disk: `DEVELOPMENT.md` "Resource discipline".
- Output to a file, a tail to context; hand back at 150 turns or 300k context.
- Never AWS credentials or envs, a `Cargo.toml [patch]` change, a `.github/` change or a secret in output. Stop clean: a dirty worktree is no delivery.

## Process governance

Non-trivial work runs under SEPMO: scope audit (every clause `PROVEN`, none `OPEN` or `REJECTED`),
Actor–Critic, per-PR delivery, retrospective. It governs only how work flows, ceding engineering to
the contract; roles bind in its `binding-manifest.md`; Actor–Critic is single-session by default.
