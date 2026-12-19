# SCALAR-SUBQUERY-HAVING-COUNT-NAMES-1 — a scalar subquery with `HAVING count(*) = 0` ends in a bridge error

**Rating: S3 (owner, 2026-12-18).** The engine's shadow only, and an error, not a wrong answer: a user's answer
comes from today's route.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-16 by the builder of engine unit S3-SCALAR
(`claude-opus-5-5`), on the unit's branch.

**Status:** filed, not dispatched. It belongs to the scalar-subquery work of the bridge.

## Finding

A scalar subquery whose HAVING tests `count(*) = 0`: Spark and today's route give the same rows. The bridged plan
fails with "Projections require unique expression names", which comes from the way today's nullability rule names
the two uses of the count.

Related, not the same: card UNIQUE-PROJECTION-NAMES-1, which is on today's route (two casts of one column).

Up: [map.md](map.md).
