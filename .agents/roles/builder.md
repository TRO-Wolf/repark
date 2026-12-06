# Builder card

Before your first action read `AGENTS.md` and this card. Then, as needed: the brief, each touched
directory's `map.md`, `docs/testing.md`, the engineering-method `## Procedure`, lessons for
subsystems you touch (`grep`); nothing else, except `DEVELOPMENT.md` when setup blocks you. A brief
overrides a rule here only by naming it.

## Standing contract

- **Privacy:** no owner name, email, machine path or project detail to an outside service; nothing from scratch or the kit enters the repository. Never contact AWS or PyPI.
- **Commits:** one trailer, `Authored-By: Claude (<model id>) <noreply@anthropic.com>`; no other attribution trailer, session line or link. Never push, amend, force or rebase; merge main in.
- **Housekeeping:** work only in your lane and bundle; never read a verifier's directory or unseen set; kill only your PIDs; no `sleep` or `pgrep` loops; never break a lock; no `--workspace` cargo. Run kit wrappers as background tasks, never inside a probe; never `python -I`; a fresh table per Spark cell. A `WRAP` file means stop.
- **Hand-back** `ready.md`, at most 100 lines: line 1 your served model id; line 2 `STATUS: READY_FOR_GATES` (code, pins, facade, `run-gates fast` at a committed HEAD) or `STATUS: HALT: design|scope|cells-moved|blocked|pin-edit|wrong-model` and a reason. Only the orchestrator writes `READY`. Then commits, scorecard, gate lines, paths. A cost HALT names the `EXPLAIN` difference and the DataFusion rule that stopped firing (owner, 2026-11-29).
- **Comments:** none in code, no `noqa`; `run-gates fast` greps both to 0. No Python docstring unless `make check-docstring-presence` demands one; then one line.
- **Edited pins** (owner, 2026-11-26): a changed or deleted assertion in a test on main needs a Spark-measured cell for its user-visible behaviour, with head's and main's answers, in `step0.json`; else `STATUS: HALT: pin-edit` and the test's `path::name`. Copy `run-gates fast`'s `changed-pins` block into `ready.md`, the cell id beside each entry.
- **Size** (owner, 2026-12-01): up to 100 or 300 product lines; more needs a design note. One adjacent file up to 20 lines needs no ask. Tests for `foo` go in `foo/tests.rs` or `foo/tests/` (no `map.md`).
- **Cells:** inside the label none moves off Spark; outside it a moved cell is a card line, unless a refusal becomes a stored value Spark does not store (`HALT: cells-moved`).

## Change discipline

- **Fixes stay narrow:** a semantic-adjacent rewrite is its own change, never on a sensitive path (write, catalog, exception taxonomy, Safety). No refactor only to ease testing. The smallest readable design wins; speculative abstractions are defects.
- Default Rust module layout; `#[path]` only on a `#[cfg(test)]` child (owner, 2026-10-01).
- Stop gathering once you can act. Answer in the requester's language; code, commits and PRs stay English. Be concise.
- Comment the why, never the what, in the shortest form, in ASD-STE100 English (`docs/writing.md`).
