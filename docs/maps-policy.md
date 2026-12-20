# Architecture-scoped maps

## Purpose

A map routes a reader to the code or document that owns a fact. Update the
map when a path, boundary or verification command changes. Record evidence
in tests and PRs. Earlier ledger sidecars are historical references.

## Where a map lives

- A `map.md` sits at a repository root, a crate, a package, or a complex subsystem boundary where it routes a task, names an owner or a boundary, or names the verification.
- A new directory does not need a map, and neither does a leaf of obvious or generated files. A new directory with a map is still allowed.
- Hand-written: no generator writes map prose. The one script that writes map files is `scripts/ledger_lifecycle.py`, which creates and edits the bin, archive and history maps (see "Ownership").

## What a map holds

- Routes, owners, boundaries and the verification for its directory.
- Not history. History lives in ledgers, PRs or `docs/history/`, never in a map.
- Transition: a map that still holds dated history is not wrong until its ratchet row is lowered. Lowering the row is the moment the history must leave.
- Keep the map focused on navigation. Historical archive maps can be
  maintained with `scripts/ledger_lifecycle.py`.

## Verification

- Lockstep warns. `scripts/check_map_md.sh` prints `WARNING:` when a directory gains an added or renamed code file and its map is not touched (owner, 2026-11-19); a modified or deleted file, or one under `task/wo/`, does not warn. It exits 0 in both modes, staged and branch.
- `scripts/sync_map_md.py --check` (`make check-map-sync`) gates link validity and duplicate rows. Coverage is reported only under `--strict`.
- `scripts/check_map_size.py` (`make check-map-size`) gates size. It runs in `make ci` and in the ci.yml guards step on pull requests.

## The size ratchet

- A tracked `map.md` may hold 200 lines and 16 KiB (16,384 bytes). Crossing either fails.
- `EXCEPTIONS` in `scripts/check_map_size.py` records a `(lines, bytes)` row for each map that was over a ceiling when the ratchet armed. The row is a ceiling: growth past it in either measure fails, and shrinkage passes with the row untouched. Rows are lowered only by a baseline update with `--update-baselines` (owner, 2026-11-18), at each release tag (a default the owner accepted on 2026-11-19).
- No row is a raised ceiling. `crates/repark-analyzer/src/map.md` held one from 2026-12-10 (200 lines, 24,576 bytes) while its rows carried the binding rules of each file; on 2026-12-11 those rows moved word for word into the "Per-file rules" section of `crates/repark-analyzer/CONTRACT.md` and the row was deleted, so the map is under the plain ceilings again.
- **A map row says what a file is and points to the contract; a rule lives in the contract** (owner, 2026-12-11). A unit that changes what a file does writes the rule in the crate's `CONTRACT.md` (its per-file rules or a card); the map row changes only when what the file is changes.
- `--update-baselines` lowers a shrunk row and deletes a row once its map is within both ceilings. It raises a row only by the growth `main` made to its map since the row was committed: the map's size at `git merge-base HEAD origin/main` less its size at the merge base of the row's commit (the oldest first-parent commit of the newest unbroken run that carries that exact row), never above the current merge-base size. Any other growth, a row not yet committed, no merge base or a new violator is refused, and it writes nothing then. The way out of a violation is a split or a condensed map.
- **Push to `main`.** On a push to `main` HEAD is `origin/main`, so the update's merge base is HEAD and that limitation is confined to `--update-baselines`. The check reds on any run; the pull-request run holds the update too (ci.yml's guards checkout is `fetch-depth: 0`).
- `EXEMPT` and `EXEMPT_PATTERNS` list the lifecycle inventories, with a reason each: the three bin maps, and the archive month maps (`task/ledgers/archive/*/map.md`). The lifecycle script rewrites them on every `move` and `archive`.
