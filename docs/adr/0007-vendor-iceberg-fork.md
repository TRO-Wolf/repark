# ADR 0007 — Vendor the iceberg-rust fork in this repository

- **Status:** Accepted (owner ruling, 2026-12-22). Supersedes decisions 1 and 2 of
  [ADR-0001](0001-own-iceberg-fork.md). Its decisions 3 to 5 stand.
- **Deciders:** project owner
- **Related:** [PROVENANCE.md](../../vendor/iceberg-rust/PROVENANCE.md),
  [DEVELOPMENT.md](../../DEVELOPMENT.md#version-pin-contract), [fork-sync.md](../fork-sync.md)

## Context

RePark consumed its Iceberg fork as a git dependency pinned to one commit. A change to table-format
code needed a pull request in the fork, then a pin bump here, and no single review or test run
covered both.

## Decision

1. **The fork's code lives in this repository.** The six crates RePark builds and their test
   utilities are copied to `vendor/iceberg-rust/` from commit
   `bc7f07c8941d4c167ebf79232fe6c7ce0139a2b9`. They are a nested Cargo workspace, excluded from
   RePark's, and keep their package names, versions and features.
2. **`[patch.crates-io]` names paths, not a revision.** `deny.toml` allows no git source.
3. **Imported files keep their Apache licence headers and existing comments.** PROVENANCE.md records
   the origin, what was left out and every modified file. A manifest of hashes makes that checkable.
4. **Engine-agnostic table-format work still belongs in the Iceberg crates**, and engine-flavoured
   work in the `repark-*` crates, as ADR-0001 decision 3 says.

## Consequences

- One pull request can change table-format code and its callers, with RePark's own checks on both.
- Repository gates that cover workspace members or `crates/` do not cover the vendored tree yet.
- The Java interoperability suites, their oracle and the Docker-backed tests stay in the fork
  repository. They run against RePark's copy only when someone runs them by hand.
- No job reports upstream drift any more. Upstream fixes arrive only when someone ports them.
