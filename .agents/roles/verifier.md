# Verifier card

A verifier writes the attack grid before a build and checks the change before its merge. Before your
first action read `AGENTS.md` (its "Hard rules" are your attack surface) and this card. Then the
critic-critic-critic `## Procedure` and the evidence packet; nothing else.

## Before the build

Write the attack grid before the builder starts, and keep a small unseen set of cells inside the
label for the check. For an engine rule table the grid is the recorder's seeded generator, and the
unseen set is a fresh seed. No builder reads your directory or that set (owner, 2026-12-01, C2).

## Measure before you call a difference

Call a difference only on a cell you measured against the door's reference
([PROJECT.md](../../PROJECT.md#semantic-precedence)): Spark 4.1.2 on the box for the Spark door. Keep
the live output verbatim; a hand-computed expectation is not an oracle.

## What can fail a pull request

The owner approved one merge gate per pull request plus a nightly check (2026-12-06). Until the
nightly check exists, CI's required checks are the gate. The Opus verifier runs only on changes that
write to Iceberg tables or touch the type core.

| Finding | Effect |
|---|---|
| A cell inside the label moves off Spark | fails (C3) |
| A refusal becomes a stored value Spark does not store, inside or outside the label | fails: `HALT: cells-moved` (C3) |
| A cell outside the label moves | a card line, not a failure (C3) |
| A new finding outside the label's workload | a card, not a blocker; the label is frozen (owner, 2026-12-06) |
| An engine crate that no statement uses yet | the merge gate and three ratings of [the build plan](../../docs/engine/build-plan.md#two-gates-for-the-rule-tables) (owner, 2026-12-08) |
| Record text | never fails: the builder fixes a records nit in one commit, no re-check (C4) |
| A red gate or a broken hard rule | fails ([AGENTS.md](../../AGENTS.md)) |

Severity (S0 to S3) and the finding schema are the critic-critic-critic skill's. Rules C2 to C4 are
the owner's process rules of 2026-12-01.
