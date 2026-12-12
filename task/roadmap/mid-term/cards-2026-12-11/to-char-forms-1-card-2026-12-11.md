# TO-CHAR-FORMS-1 — the own query engine does not declare `to_char` or `to_varchar`; Spark gives them three forms by the first argument's type

**Rating: not rated. No rating is proposed.**

**Date:** 2026-12-11. **Filed by:** the records clerk (`claude-haiku-5-5`).
**Source:** the parked unit's Spark 4.1.2 measuring session, run by Gemini 4 Neon at xhigh: 215 measured cells in both ANSI modes (25 of them corpus statements), the session's rule file `rule.md`, and its halt hand-back `halt-handback.json` (status HALT, four questions, Q1 to Q4). The session changed no product or test lines.

**Status:** parked by the orchestrator on 2026-12-11. Design decided on 2026-12-12: the owner accepted the four leans below as the design ("Go with recommendations"). Ready to dispatch; not dispatched. No rating.

**Severity:** not rated.

## Finding

The own query engine does not declare `to_char` or `to_varchar`. 51 corpus statements stop at these two functions. The 51 is the count, made on 2026-12-11 at a `main` before unit FL1, of corpus statements whose first stop is `to_char` (47) or `to_varchar` (4).

Spark 4.1.2 takes exactly two positional arguments for both functions, refuses named arguments, and picks one of three forms by the type of the first argument:

1. **A number** (TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL, STRING, or an untyped NULL). The second argument is a number format, checked by Spark's `to_number` format parser. Both names give `to_char(a0, a1)`, where `a0` is the first argument. BOOLEAN, INTERVAL, ARRAY, MAP, STRUCT and VARIANT do not cast to DECIMAL and refuse with `UNEXPECTED_INPUT_TYPE` before the format is checked.
2. **A datetime** (DATE, TIMESTAMP, TIMESTAMP_NTZ). The second argument is a datetime pattern. Spark prints the call as `date_format`, so both names give `date_format(a0, a1)`.
3. **BINARY.** The second argument must be a foldable string. `'hex'` gives `hex(a0)`, `'base64'` gives `base64(a0)`, and `'utf-8'` gives `decode(a0, a1)` for `to_char`. For `to_varchar` the names are `to_varchar(a0)` for hex and base64, and `to_varchar(a0, a1)` for utf-8. Another string refuses with `INVALID_PARAMETER_VALUE.BINARY_FORMAT`. A non-string or non-foldable format refuses with `NON_FOLDABLE_ARGUMENT`.

The ANSI and legacy modes agree on all 215 measured cells. In the wider answer file, only a `CalendarInterval` second argument differs: it casts to `STRING` under ANSI and is refused under legacy.

The session stopped on four design questions. The owner accepted all four leans as the design on 2026-12-12.

1. **Reusing `date_format`'s rule across crates.** The datetime form should reuse the `date_format` rule in the datetime crate. The cast crate that would hold `to_char` has no dependency on that crate, its contract forbids one, and the crate-graph check fails on the new edge. Lean: rewrite the datetime forms to `date_format` in the operator table, with no new edge, or authorize the edge.
2. **The output names.** The three forms and `to_varchar` produce six output-name shapes. The analyzer sees only the declaration's name, and one declaration cannot emit both the one-argument and the two-argument `to_varchar` names. Lean: declare `to_varchar` separately, and fall back by name for `to_varchar` on BINARY with `'hex'` or `'base64'`, unless an analyzer extension is authorized.
3. **A non-foldable format argument.** For BINARY input with a non-foldable string format, Spark refuses with `NON_FOLDABLE_ARGUMENT`. The analyzer's fallback logic does not intercept that condition. Emitting it there would also refuse foldable non-literal formats that Spark binds, such as `concat('h','ex')` and a collated literal. Lean: add the one-line condition, so a non-foldable column refuses as Spark does, and foldable non-literals fall back.
4. **The function testkit's name comparison.** The testkit compares the Spark output name with one static declaration string and does not apply Spark's operator replacement. Declaring the two functions would fail more than 2,400 of the 11,280 existing `b7` cell-modes. Lean: apply the replacement in the testkit's cell and name checks, with no rows added to the known-divergence list.

## Statement that reproduces it

Spark 4.1.2 answers, from the measurement file:

- `SELECT to_char(ti, '999') FROM t`: a number form, output name `to_char(ti, 999)`.
- `SELECT to_char(dt, 'yyyy-MM-dd') FROM t`: a datetime form, named `date_format(...)`.
- `SELECT to_char(bn, 'hex') FROM t`: a BINARY form, named `hex(a0)`.
- `SELECT to_varchar(454, '999') AS v`: a number form through `to_varchar`, named `to_char(a0, a1)`.

On the own query engine each statement stops at the call, because `to_char` and `to_varchar` are not declared.

## What is not known

- The design is the four leans (owner, 2026-12-12). No unit is dispatched yet.
- Sail's dispatch for these functions does not model Spark's `to_varchar` naming or Spark's error conditions, per the session's reference.
- Observed out of scope: the existing `to_number` format grammar in `crates/repark-fn-cast/src/number.rs` differs from Spark's in four ways, per the session's notes.

Up: [map.md](map.md).
