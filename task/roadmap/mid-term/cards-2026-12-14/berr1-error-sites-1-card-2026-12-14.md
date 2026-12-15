# BERR1-ERROR-SITES-1 — plans BERR1 moved from one bridge error to another, with each DataFusion site

**Rating: not rated.** This card is the record the owner's BERR1 exception asks for (2026-12-14, option 1): a plan may
land on another bridge error only when the hand-back names its failing DataFusion site and a card records it.

**Date:** 2026-12-14. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** BERR1's fourth build round, which read each site from the error text; its recheck confirmed grid 5502,
6233, 13144 and corpus 30961, 54287 in `simplify_expressions`.

Each plan was a map-call or set-operation-chain error at main `8120f044e`, and is a different bridge error at
BERR1's head.

| Error now | DataFusion site | Plans |
|---|---|---|
| Arrow cast errors (cannot cast a string, cannot cast a value, Boolean) and `Found unmasked nulls for non-nullable StructArray` | Arrow's cast or struct validation, while `simplify_expressions` folds a literal now that the map call plans, e.g. `CAST(map('a', 'abc') AS MAP<STRING, INT>)`; Spark answers NULL or `CAST_INVALID_INPUT` by mode | grid 13144, 13476; corpus 3623, 6924, 6940, 8503, 29613, 30961, 35374, 54287, 68553, 69523 |
| `Function 'if' \| 'array' \| 'coalesce' user-defined coercion failed` | the function's `coerce_types` over an empty `map()` argument | corpus 38942, 65536, 65787 |
| `[INCOMPATIBLE_COLUMN_TYPE] UNION` | the session's union type rule in the kept analyzer list | corpus 53852 |
| `Unsupported CAST from Struct(...)` | DataFusion's cast check on a union of a NULL or an array of structs cast to the union's struct type | grid 5502, 6233; corpus 8933, 26759 |
| `a panic in the bridge` | [BRIDGE-PANIC-MAP-ARRAYS-1](bridge-panic-map-arrays-1-card-2026-12-14.md) | grid 7530; corpus 41178, 59183 |

Up: [map.md](map.md).
