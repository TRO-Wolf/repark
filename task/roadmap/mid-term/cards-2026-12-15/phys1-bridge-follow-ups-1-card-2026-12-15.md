# PHYS1-BRIDGE-FOLLOW-UPS-1 — bridged plans that fail at run, and two checks the bridge could hold

**Rating: not rated.** Shadow only: each failure is caught and recorded, and no user's answer depends on it.

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** the independent checks of engine units B1b-2b2 (#1606) and PHYS1 (#1608).

## Items

1. **VALUES-STRUCT-NULLABLE-1.** `VALUES (named_struct('x', 1, 'y', 'a')), (named_struct('x', CAST(NULL AS INT), 'y',
   'b'))` bridges and fails at physical planning (`column types must match schema types`).
2. **ARRAY-COLUMN-ARG-1.** `explode(array(array(k), NULL, array())) FROM l` bridges, and its run panics in Arrow
   (caught). The bridge needs the input schema at the call. `SELECT explode(array(array(1), NULL, array()))` panics the
   same way ("Arrays with inconsistent types passed to MutableArrayData").
3. **BRIDGE-SIGNATURE-CHECK-1.** A call that is not widened, whose argument type differs from its DataFusion signature,
   records `bridged` and errors at run (shown by stripping the analyzer's cast from `regr_sxx`). The rule holds (an
   error, not a wrong answer); the bridge could refuse it at translation.
4. **A dead path.** `generate.rs` cross-joins `range` with an input of more than one row; no bound plan reaches it (seven
   range-join shapes are identical with the path replaced by a not-bridged stop). Remove it, or make it a stop.
5. **TUPLE-WILDCARD-GATE-1.** A tuple match with `_ =>` over `DataType` passes `engine-clippy`
   (`wildcard_enum_match_arm` does not see tuples), so nothing stops one returning. `check-engine-match-arms` could.

Up: [map.md](map.md).
