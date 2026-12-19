# BRIDGE-NVL2-COMPATIBLE-1 — `nvl2` over a declared call or a nested field ends in a bridge error

**Rating: S3 (owner, 2026-12-18).** The engine's shadow only, and an error, not a wrong answer: a user's answer
comes from today's route.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-16 by the builder of engine unit D-FNNULL
(`claude-opus-5-5`), on main.

**Status:** filed, not dispatched.

## Finding

`nvl2(x, a, b)` where an argument is a declared function call or a nested field: the bridged plan fails with the
bridge error "Assertion failed: compatible". Today's route answers the statement as Spark does. The plan is
counted as a bridge error in the measure, so it holds no wrong row; it is one shape the bridge does not carry yet.

Up: [map.md](map.md).
