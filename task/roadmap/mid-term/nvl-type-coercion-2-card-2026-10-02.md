# NVL-TYPE-COERCION-2 — one pre-coercion, mode-aware rewrite for the nvl family

**Filed: 2026-10-02 from the #888 park** (owner "Okay park it", 2026-10-01;
sources: the #888 park note (<https://github.com/TRO-Wolf/repark/pull/888#issuecomment-5933337339>),
`/tmp/oc-worker/direct/wo/review-888-fable/README.md`,
`/tmp/oc-worker/direct/wo/review-888-fable/exp-rule-before-coercion.diff`,
`/tmp/oc-worker/direct/wo/review-888-fable/p12-exp.json`, and
`/tmp/oc-worker/direct/wo/overnight-2026-09-29-owner-items.md` lines 93–101;
all verified present 2026-10-02. PR #888 stays a draft at `be5193c3`
(`fix/nvl-type-coercion-1`); the round-10 fold head `54bc9ac2` stays parked on
`wip/fix/nvl-type-coercion-1-2026-10-01`. The PR's comments were not re-read in
this lane). **Severity:** S1 in default mode (round-11 finding VN12-2). Re-rated S1 by the owner on 2026-11-29 for its silent wrong writes (step 0 append below).
**Status:** parked by the owner on 2026-12-01 after delta 1 (variant C); see the last section. **Target:** mid-term, design first — **an Opus
design sketch comes before any code.**

## The divergence it records

Spark types `nvl` / `ifnull` / `nvl2` / `nullif` per ANSI mode (`nvl('a', 5)`
is BIGINT with ANSI on, STRING with ANSI off). RePark's UDFs cannot see the
flag, and `SparkNvlFamilyRewrite` runs after `type_coercion`, so a parent
coerces against a declared type the rewrite then changes. Every fold round
from VN4 to VN12 layered a heuristic on this fault instead of removing it;
round 11 found the fold made the default mode worse (VN12-2, S1: 61
base==Spark cells regress under ANSI on; 141 PR pins fail at `54bc9ac2`).

## Repro and measured answers

A measured experiment (an uncommitted 15-line edit moving
`SparkNvlFamilyRewrite` to immediately before `type_coercion`, saved as
`exp-rule-before-coercion.diff`; the lane was reverted to a clean `54bc9ac2`
afterwards) was run against the fold head `54bc9ac2`, base `02c2f1be` and the
round-11 Spark data. From `review-888-fable/README.md`:

| | `54bc9ac2` | experiment |
|---|---|---|
| p12 (172 nested cells) cap-b | 31 | 15 |
| p12 head == Spark | 76 | 92 (base 98) |
| p12 ANSI-off cells moved | – | 0 |
| p12 cells that were == Spark and now are not | – | 1 (`greatest(nvl(ndec, dec), s15)` F.expr: Spark refuses, head answers) |
| nvl pin files (9) failing | 141 | 170 (19 fixed, 48 new) |
| `tests::ltz_store::stacked_minus_under_nvl_probes_and_stores` | red | red |

The 48 new pin failures share one cause: the rewrite now runs before the
Spark TIMESTAMP literal gets its session zone, so `nvl(TIMESTAMP, ...)` types
`timestamp_ntz`. The review calls this an ordering detail (literal typing
must precede the rewrite), not a flaw in the direction. The experiment's
per-cell answers are recorded in `p12-exp.json`.

## Scope

The design direction, per the memory: one pre-coercion, mode-aware rewrite,
and delete the base route, `core_declared`, the fexpr markers, the F.expr
`type_coercion` strip, and the ceiling mirror evaluator. The 15 remaining
cap-b cells are the OUTER function's coercion and belong to
COALESCE-ANSI-WIDEN-1, not to this unit.

## Out of scope

- COALESCE-ANSI-WIDEN-1 (bare `coalesce`/`array` widening; its own card).
- Any further fold on `54bc9ac2` (owner ruling: the round-10 fold was the
  last; "Do not resume Muse folds on #888").
- ANSI-off behaviour: the experiment moved 0 ANSI-off cells, and the unit
  must keep it that way.

## Clauses (draft)

- **C-001** The nvl family binds Spark's per-mode type on both doors.
- **C-002** The 61 VN12-2 regressed cells answer Spark again.
- **C-003** The listed machinery is deleted, not bypassed.
- **C-004** Zero ANSI-off movement against the round-11 data.

## Pointers

- Up: [map.md](map.md) · Sibling card:
  [coalesce-ansi-widen-1-card-2026-10-02.md](coalesce-ansi-widen-1-card-2026-10-02.md)
  · Design direction (evidence location):
  the #888 park note (<https://github.com/TRO-Wolf/repark/pull/888#issuecomment-5933337339>)
  · Experiment (evidence location):
  `/tmp/oc-worker/direct/wo/review-888-fable/README.md` with
  `exp-rule-before-coercion.diff` and `p12-exp.json`



## Append (2026-11-16): nullif takes the common type, from Fable's sweep

Fable's type-pair sweep of 2026-11-16 (family 6) measured `nullif` beside two integer widths: `nullif(INT, BIGINT)` types `int` on Spark and `bigint` on main, in both ANSI modes (cells `f:nullif:INT:BIGINT` and `t:nullif:INT:BIGINT`, class T). The values agree in the measured rows, so only the type differs. This card names `nullif` in the nvl family's per-mode typing, so the cell belongs to this seat. Measured before #1341 and #1345, on main's package `pkg-ddu1-7b21bde3` against Spark 4.1.2. Reproduction: `python3 <scratchpad>/sweep/v.py f:nullif:INT:BIGINT`, with `<scratchpad>` the Fable sweep scratch folder (not committed).

## Append (2026-11-29): step 0 measured the family on main 862d7155a

Owner word ~01:15Z 2026-11-29: "Yes to a measure-only step 0 for NVL-TYPE-COERCION-2 on slot c after #1448's
verifier; no product code." Run by `claude-opus-5-5`, 101,400 grid cells plus 8,068 write cells against Spark 4.1.2.
Functions `nvl`, `ifnull`, `nvl2`, `nullif`, with `coalesce` as the control. Doors SQL, `F.expr`, `selectExpr` and
typed. 71 operand pairs as literals and as columns, nine positions, CTAS and INSERT into Iceberg and Parquet read
back on Spark, and eight sessions (built LTZ, built NTZ and runtime NTZ, New York and UTC, ANSI on and off). No
timeouts. Every cell is in the step 0 scratch folder (`step0.json`), not committed.

**The seat moved.** `SparkNvlFamilyRewrite` never reached main (`git log -S` finds no commit under `crates/`). On main
the text doors bind DataFusion's `NVLFunc` directly (`datafusion_functions::core::nvl::NVLFunc::new`,
`Signature::uniform(2, SUPPORTED_NVL_TYPES)`, aliased `ifnull`). Its type list has no Decimal, Date, Timestamp,
Binary, List, Map or Struct. The typed `F.nvl`/`F.ifnull` build `coalesce` and have no fault of their own.

**The cause is mostly mode-blind, not per-mode.** Of 17,512 in-family cells that diverge, 538 (3 %) depend on ANSI
mode. That slice is `nvl('abc', int)`, which answers `'abc'` where Spark ANSI raises `CAST_INVALID_INPUT`, and
`nvl(int, '42')`, which types `string` where Spark types `bigint`. The rest answer the same in both modes:

| family | cells | wrong stores (value / type) |
|---|---:|---:|
| A1 decimal to `double` (NVL-DECIMAL-DOUBLE-1) | 5,962 | 320 / 192 |
| A2 date, timestamp, timestamp_ntz, binary, array to `string` | 5,652 | 128 / 296 |
| B `nullif` takes the comparison common type (`NullIfFunc`, `Signature::comparable(2)`), not the left type | 3,229 | 32 / 48 |
| A3 map, struct refused at `type_coercion` | 1,632 | 0 / 0 |
| A4 ANSI string and number typing (this card's original S1) | 538 | 0 / 24 |
| C `nvl2` own (`NVL2Func::coerce_types`, `type_union_coercion`) | 499 | 8 / 14 |

**Wrong stores: 1,062 in family** (488 wrong values). The worst is an `INSERT` of `nvl(m, m)` into a correctly declared
DECIMAL(38,10) column, which stores `1234567890123456900000000000` for `1234567890123456789012345678.0123456789`.
Others: `nullif(bigint, double)` stores 9007199254740992 for ...993; an array is stored as the text `[1, 2]`; date~ntz
is stored as the string `2024-03-10`.

**Scope for the design sketch.** One Spark-typed rewrite of `nvl`/`ifnull`/`nvl2` (and `nullif`'s left-type return) on
the text doors. It runs before DataFusion's signature coercion and takes the Spark common type per mode; the
signature coercion is what this unit removes. C-004 holds as measured: ANSI off differs from ANSI on only in the A4
slice. Proposed clauses:

- **C-005** No `nvl`/`ifnull`/`nvl2`/`nullif` store differs from Spark's in type or value across the step 0 write matrix.
- **C-006** `nullif` answers the left operand's type on every door, typed `F.nullif` included.
- **C-007** The typed `F.nvl`/`F.ifnull` answers stay equal to `coalesce`'s.

**Outside the unit, measured:** 4,831 cells shared with `coalesce` (`date_add` over a timestamp, `float + 1`, `int~'42'`
for COALESCE-ANSI-WIDEN-1, Parquet tinyint/smallint stored as `int`). In NTZ sessions, a union-built `TIMESTAMP`
column types LTZ with shifted values, and in built NTZ `CAST(str AS TIMESTAMP_LTZ)` comes out shifted. Main's
`CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ)` answers 03:30. These three belong to the NTZ family; 4,830 cells were
set aside for them.

**Rating (the owner, 2026-11-29):** S1. The owner's twin rule, clause (d), verbatim: "The twin's wrong answer is on a card before merge, S1 if it is a silent wrong write. NVL-TYPE-COERCION-2 is S1 on that ground."

**Label:** the label's blocking set lists this card in the owner's rulings record of 2026-11-29, [rulings-2026-11-29.md](../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-29.md).

## Delta 1, variant C (2026-12-01): measured, then parked

Variant C, ruled by the owner at about 10:20Z: the widening rule skips `nvl`/`ifnull` beside a `STRING` only with
ANSI off; ANSI on keeps the cast. Head `ecc56f9ff` (main `2e9623e30` merged), 135 added product lines, not
pushed. Measured on one package against main `2e9623e30` and Spark 4.1.2:

- **The 33,080 cells:** 12,160 moved onto Spark and 8 moved off. The 8 are `F.expr` with ANSI off, in projection,
  `CASE`, comparison and grouping, in a session built `TIMESTAMP_LTZ` in New York: the cause is
  [FEXPR-LITERAL-ANSI-CONTEXT-1](cards-2026-11-30/fexpr-literal-ansi-context-1-card-2026-12-01.md). The SQL door and
  `selectExpr` moved none off; with ANSI on no door moved any off.
- **The texts not in timestamp form** (date-only, no seconds, a `T` separator), 3,760 cells in both ANSI modes:
  834 moved onto Spark and 70 off. 54 are the same `F.expr` cause. 16 are comparisons with ANSI on in sessions
  that use `TIMESTAMP_NTZ`, where the head types the daylight-saving-gap literal as a zoned timestamp (03:30; Spark
  02:30).
- **Writes unlike both main and Spark:** 84. In 12, main refuses and the head stores: the 4 run-time
  `TIMESTAMP_NTZ` `INSERT` cells with the daylight-saving text that the owner named an exception, and 8 more of
  the same kind. 28 go from one wrong value to another, 32 from a wrong value to a refusal, and 12 are refused by
  both with different rows.
- **Facade:** 49,945 cases, the 4 allow-listed failures only. **Cost** against main: at most 0.988× on every
  shape.
- The Python pins on the head and the four mutants did not run (a path error). They stay uncommitted on the
  branch.

The owner, 2026-12-01, about 13:45Z (item A3): "NVL. Parked. No option A and no option B now. Keep the branch at
ecc56f9ff with its uncommitted pins."

**Label (the owner, 2026-12-01, the re-rating):** not label-blocking; the S1 rating stays. Reason: [the workload re-rating](../../wo/ice-v2-flat-aws-label-1/design/rerating-2026-12-01.md), section "Ruled".
