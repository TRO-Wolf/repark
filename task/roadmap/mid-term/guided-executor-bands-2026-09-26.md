# GUIDED-EXECUTOR-BANDS-1 — executor work-order shape follows the engine's Terminal-Bench 4.0 band

**Filed:** 2026-09-26 by the orchestrating session under owner ruling.

## 1. What was observed

- The Muse Spark round on U11 (edge resolution, 2026-09-25) halted on rulings the work order had left
  open and produced nothing mergeable in six hours; the salvage was an Opus triage round on top.
- Every Opus 5.5 round on the same unit produced merged commits.
- The cost claim first attached to that comparison ("roughly ten times") was not a measurement and was
  withdrawn. The measured picture: Muse is a flat subscription (zero marginal Claude quota); Opus rounds
  spend the weekly Claude quota (49 Opus sub-agent rounds since the 2026-09-25 morning read 746 M cached
  tokens; a fixer round 10 to 60 M, a verifier 3 to 16 M, a full PR loop about 110 M).
- The pattern is not Muse-specific: executors below a capability line do the code well when the answer
  is pinned and wander or halt when the order leaves a decision open.

## 4. Deferred

- A per-engine step budget in the launchers (today the work order states it).
- A mechanical check that a guided engine's work order pastes a Spark answer (today the orchestrating
  session's read of the order is the gate).
