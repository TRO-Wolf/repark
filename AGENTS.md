# Working on RePark

Start with [the current objective](STATUS.md#now). Use the [roadmap](ROADMAP.md)
for milestones and [project goals](PROJECT.md#semantic-precedence) for SQL semantics.
For an explicit request, work on that request. Keep other work and local edits intact.

## Deliver a change

1. Identify the expected result and the smallest test that can disprove it.
   Read the [architecture](ARCHITECTURE.md) and relevant subsystem map as needed.
2. Ship tests with code. Exercise affected entry points per [testing](docs/testing.md).
   For write changes, verify stored rows, snapshots, failure paths and retries.
   Report compatibility gaps. Never turn an incorrect result into a passing baseline.
3. Run focused tests first, then [verify](DEVELOPMENT.md#gate-roster) with
   `make verify` and any affected Python or live suites. Report failures and gaps.
   Keep affected maps accurate. Update STATUS when the objective or its evidence changes.
4. Put the outcome, checks and remaining risks in the PR. Target `staging` for
   integration. Commit, push and merge only with explicit authorization. Merge
   only the tested revision after CI passes. Promotion to `main` and publication require separate approval.

## Engineering boundaries

- Keep the native and Spark SQL doors separate. Route execution through Session.
  Python builds plans. The Rust engine executes them. Keep bindings thin.
- Iceberg code lives in this repository: vendored under `vendor/iceberg-rust/` and
  consumed by path. Imported files keep their Apache licence headers and existing
  comments. Do not fork DataFusion or depend on Sail, PySail or lakeserve.
- Follow [development conventions](DEVELOPMENT.md#mechanical-structure-gates).
  Preserve source limits, dependency boundaries, tests and security checks.
- Opus means `claude-opus-5-5` or above; Opus 5.0 is banned.
- Anthropic models write no comments in code: Rust, Python, shell, TOML, YAML and
  every other source file. Licence headers are the one exception. Put reasons in Markdown.

## Safety

- Keep credentials, production data and local configuration out of Git and logs.
  PR checks use hosted runners without secrets. Live AWS runs require merged code,
  explicit authorization and OIDC in CI.
- Require explicit permission before deleting a table in Glue or S3 Tables,
  deleting S3 data or changing IAM. Use sanctioned Iceberg paths for writes.
- Ask before changing production labels, promoting releases or making irreversible changes.
