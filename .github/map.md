# map — .github/

## Purpose

CI/CD, dependency automation and Rust dependency caches. Tier 1 (every PR, no secrets, GitHub-hosted, read-only token) landed in phase 1;
**tier 2 (live oracle + live AWS, merged code only) landed at phase-3 PR-6** (`parity-live.yml`,
`aws-acceptance.yml` — nightly + dispatch, never `pull_request`, never required); tier 3
(benchmarks) lands in later phases.

## Contents

- [workflows/](workflows/map.md) — GitHub Actions gates, build measurements and warmers.
- [Rust dependency cache](actions/rust-cache/action.yml) — build inputs and trusted writers.
- `dependabot.yml` — weekly grouped dependency PRs (cargo + uv + github-actions; docker added
  later). Carries the DataFusion-family rule: never merge a bundled DF/Arrow major bump — split
  it. Since 2026-08-13 the rule is enforced by a cargo `ignore` block (DF/arrow/parquet majors,
  `object_store` minors, `iceberg*` entirely — `vendor/iceberg-rust/` is the real source).
- `zizmor.yml` — zizmor config: accepted-risk suppressions (if any); currently empty. The gate
  is otherwise blocking.

## I want to...

| ...do this | go to |
|---|---|
| Change a CI gate | [workflows/map.md](workflows/map.md) |
| Adjust dependency automation | `dependabot.yml` |
| Suppress a zizmor finding (with rationale) | `zizmor.yml` |

## Pointers

- Up: [../map.md](../map.md)
- Related: gates mirror [../Makefile](../Makefile); supply-chain policy in
  [../SECURITY.md](../SECURITY.md); release engineering in [../docs/release.md](../docs/release.md).

## Debug

First checks: workflows are validated by their first run; `make ci` mirrors the core gate
locally, `make preflight` the full CI surface.
Escalate to: [../map.md#debug](../map.md).
