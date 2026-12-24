# Contributing to RePark

RePark is **source-open, contribution-gated**. See [current status](STATUS.md)
for releases, known limitations and the active engineering objective.

## What is welcome now

- **Issues and bug reports** — very welcome. Include the smallest reproduction you can, the RePark
  version/commit, and (for engine behavior) the expected result from the engine you are comparing
  against (Spark, Trino, DuckDB).
- **Discussion and design feedback** via issues.
- **Security reports** — privately, per [SECURITY.md](SECURITY.md), never as a public issue.

## What is not accepted yet

**External code pull requests are not accepted yet.** Please open an issue
to discuss the problem or proposed change with the maintainer.

## Maintainer workflow

Use the [contributor guide](AGENTS.md) and [development commands](DEVELOPMENT.md).
Include [tests](docs/testing.md) with the change. Open a PR against `staging`
with the expected outcome, verification results and remaining risks. Merge the
tested revision once CI is green and someone who did not write it has reviewed the
diff: a person, or an agent session that took no part in the change, who records in
the pull request what was checked. [AGENTS.md](AGENTS.md#who-decides) says who may
merge and promote to `main`; a [release](docs/release.md) is the owner's decision.

## Security

See [SECURITY.md](SECURITY.md) for how to report a vulnerability privately.
