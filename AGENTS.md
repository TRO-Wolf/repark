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
   integration. Title the PR `type(scope): sentence`, as the history does: `fix`,
   `feat`, `perf`, `refactor`, `test`, `docs`, `ci` or `chore`. Committing, pushing a
   branch of your own and opening the PR in this repository need no authorization.
   Merge only the tested revision after CI passes; [Who decides](#who-decides) says who
   may merge, promote and publish, and [promotion](DEVELOPMENT.md#promotion) defines
   its terms.

## Who decides

Decide and act, then report it in the status. Ask about what is the owner's, and
about anything this section does not name.

- **Yours to decide.** The fix of a measured defect: wrong stored data, a failure
  where the door's reference answers, or a slowdown against a [recorded baseline](PROJECT.md#performance-posture).
  Wrong stored data goes first, ahead of feature work; the rest follows the
  [priority order](PROJECT.md#priority-order-when-goals-collide). A refusal by
  name where the reference refuses or data would be lost. Tests, measurements,
  CI, tooling and documents. The order of work inside an [adopted program](ROADMAP.md#programs-beside-the-milestones).
  Cleanup that can be undone: a merged branch, an issue a merge made moot,
  your own scratch. Writing a rule the owner has stated into the documents.
- **Allowed when the conditions hold.** Merge into `staging`: the tested
  revision, CI green, reviewed by someone who did not write it. Promote
  `staging` to `main`: the candidate checks pass and no regression from the
  batch is open. After a promotion, run the AWS acceptance set from `main`, one
  run at a time; a red run is reported, never repeated.
- **The owner's.** Publishing, tags and releases. IAM. Deleting a table or data
  in Glue, S3 Tables or S3. Production labels and cutovers. Anything public
  under the owner's name. What the product is: its scope, its formats, the look
  of its output. Money. The machine and the models. An exception to this file.

A trade of speed for data safety of up to 3 % on the reference workloads, measured
and bounded as [the performance posture](PROJECT.md#performance-posture) says, is
yours to make; a larger one is the owner's. A filed rule outranks a
recommendation. Every decision made under this section is listed in [the status](STATUS.md#agent-decisions)
with the rule it used and how to undo it.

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
  PR checks use hosted runners without secrets. Live AWS runs require merged code
  and OIDC in CI. The nightly run is scheduled. The acceptance set after a promotion
  is the only other run an agent starts ([Who decides](#who-decides)); every other
  dispatch is the owner's.
- Require explicit permission before deleting a table in Glue or S3 Tables,
  deleting S3 data or changing IAM. Use sanctioned Iceberg paths for writes.
- Ask before a change that cannot be undone, such as rewriting pushed history or
  deleting unmerged work.
- Only the owner changes [Who decides](#who-decides), this list, the terms of a
  [promotion](DEVELOPMENT.md#promotion) or what the AWS acceptance workflow does in AWS.
- Name another project's issue, pull request or commit in plain words, never as
  `owner/repo#N` or by its URL, in a commit, a pull request or a comment. GitHub
  posts a public link back on that project's page, and it cannot be removed.
