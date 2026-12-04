# COALESCE-ANSI-WIDEN-1 — bare coalesce/array widening over STRING with DATE, BINARY and DECIMAL

**Filed: 2026-10-02 from the #888 review** (sources:
`/tmp/oc-worker/direct/wo/review-888-fable/README.md` and
the #888 park note (<https://github.com/TRO-Wolf/repark/pull/888#issuecomment-5933337339>),
both verified present 2026-10-02;
`/tmp/oc-worker/direct/wo/overnight-2026-09-29-owner-items.md` line 101 names
this card: bare `coalesce`/`array` STRING × {DATE, BINARY, DECIMAL}).
**Severity:** wrong answers / loud refusals, ~~not yet rated (owner)~~ S1, not label-blocking, named in the label (owner, 2026-12-02 about 11:40Z).
**Status:** pre-existing on base. **Target:** mid-term.

## The divergence it records

Bare `coalesce` / `array` (and `upper`) over STRING mixed with DATE, BINARY
or DECIMAL refuse or mistype on base where Spark widens. This is the OUTER
function's coercion, not the nvl family's: after the review's experiment
moved the nvl rewrite before `type_coercion`, the 15 remaining cap-b cells
were all this gap. Base only "got them right" through `nvl`/`nullif` because
DataFusion's core `nvl` and `nullif` mistype their result in a way that
happened to feed the outer function a type it could handle.

## Repro and measured answers

Measured on base versus Spark 4.1.2 (from `review-888-fable/README.md`):

| Cell | Base | Spark |
|---|---|---|
| `coalesce('2024-01-02', DATE'2024-01-02')` | refuses | `date` |
| `array(sdt, dt)` | refuses | `array<date>` |
| `upper(TIMESTAMP)` | refuses | `string` |
| `coalesce(1.50BD, '1.5')` | types `decimal(3,2)` | `double` |

BINARY shapes are not yet measured under ANSI off; the ANSI-on measurement is in the dated section below. Repro to run on the day: bare
`coalesce` / `array` over STRING × BINARY under ANSI on and off, on the
facade, F.expr and SQL doors, against live Spark 4.1.2.

## Scope

Widening of bare outer functions (`coalesce`, `array`, and the measured
`upper` cell) over STRING mixed with DATE, BINARY and DECIMAL, under both
ANSI modes, on every door.

## Out of scope

- NVL-TYPE-COERCION-2 (the nvl-family rewrite; its own card).
- Reintroducing the accidental base behaviour (relying on DataFusion's
  `nvl`/`nullif` mistype to feed the outer function) counts as a regression,
  not a fix.

## Clauses (draft)

- **C-001** The four measured cells answer Spark's type and value.
- **C-002** BINARY shapes are measured against the oracle and pinned.
- **C-003** The nvl-nested p12 cells keep their experiment answers.

## Promoted text on the overwrite doors (rated S2, 2026-12-01)

`INSERT OVERWRITE`, `INSERT … BY NAME`, `MERGE` (insert and update) and `UPDATE` refuse a text promoted beside a
number, such as `CASE WHEN … THEN '1.5' ELSE 2.5D END` into a `DOUBLE` column, where Spark promotes the text and
stores. Their store gates judge DataFusion's type after coercion, which is `STRING` for these expressions. Measured
2026-12-01 by the DOUBLE/FLOAT step 0 under STORE-STRING-ASSIGN-1, on main `9a01c613e` and Spark 4.1.2 with Iceberg
1.11.0: over 2,664 promoted-text cells into `DOUBLE` and `FLOAT`, main refuses 191 that Spark stores. Rated S2, not
label-blocking, by the owner (2026-12-01): "promoted text refused on the overwrite doors S2, as a line on the
widening card."

## Measured 2026-12-02 (the owner's answers, about 11:40Z)

The input condition (item 3 of the owner's answers of 2026-12-02 about 11:40Z): `coalesce` or `array` over text beside DECIMAL, DATE or BINARY refuses, or types DECIMAL and rounds the text to the DECIMAL's scale.

Measured by Fable on main `5bc8993b9`, Spark 4.1.2, local catalog, with ANSI on: 32 cells. 13 refuse. 12 type DECIMAL where Spark types DOUBLE, and 4 of those 12 give a different number. This measurement covers the BINARY shapes that the repro sentence above lists as open.

Rating: S1, not label-blocking, named in the label (owner, 2026-12-02 about 11:40Z). The label line is item 21 of [label-text.md](../../wo/ice-v2-flat-aws-label-1/design/label-text.md), section 2.2. The ruling is [rulings-2026-12-02.md](../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-12-02.md), section 3, item 3.

## Pointers

- Up: [map.md](map.md) · Sibling card:
  [nvl-type-coercion-2-card-2026-10-02.md](nvl-type-coercion-2-card-2026-10-02.md)
  · Evidence (evidence location):
  `/tmp/oc-worker/direct/wo/review-888-fable/README.md`
