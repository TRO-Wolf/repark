# Card TRANSITION-DAY-ARITHMETIC-1: wall clocks and elapsed time on DST transition days

**Date:** 2026-10-08. **Filed by:** Claude (Haiku 5.5), docs lane, from the orchestrator's brief.
**Ruled:** 2026-10-08 (owner's PM delegate, relayed by the owner): accept and card the ledger's
C-016 cells, with residue class R-4 of ZONE-HORIZON-RENDER-1.

**Status:** open. Not scheduled. Source: the ZONE-HORIZON-RENDER-1 ledger, fold 1, finding 3 (S1)
and the declared 16 (its R-4 and R-5 rows):
[zone-horizon-render-1-ledger.md](../../ledgers/staging/zone-horizon-render-1-ledger.md).
The unit that found the cells is [zone-horizon-render-1-card-2026-10-07.md](zone-horizon-render-1-card-2026-10-07.md).

**Status 2026-12-18:** scheduled after the containment unit CONT1 (the owner, 2026-12-18, "Yes to all" to the
orchestrator's recommendations). Still wrong, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator, in an America/New_York session: `TIMESTAMP
'2024-03-09 12:00:00' + INTERVAL 1 DAY` is `2024-03-10 12:00:00` on Spark and `2024-03-10 13:00:00` on RePark; an
INSERT stores it.

## Why

ZONE-HORIZON-RENDER-1 made every instant and wall-clock render read the final DST rule after 2099,
through `repark_common::zone_horizon`. Main had no zone transitions after 2099, so the defects in
this card answered Spark there by accident. With the real transition days in place they show after
2099 as well. They already show at 2099, so the defect exists at every year. It was hidden only by
the absence of transitions.

**The defects** (R-4 of the ledger, measured on its grid):

- `unix_timestamp('<gap wall>')` raises `CANNOT_PARSE_TIMESTAMP` where Spark shifts the wall clock
  forward.
- `timestamp ± INTERVAL` and `months_between` read the wall clock on a transition day where Spark
  reads elapsed time.

**The count.** The ledger's R-4 class holds 104 cells on its grid, and its row gives 20 of them at
2099, the control year. This card uses the ledger's 20. The verifier's 27-zone grid counts 1,208
cells after 2099: 629 `months_between`, 150 `unix_timestamp` in a gap, 279 `TIMESTAMP_NTZ` of a gap
wall and 150 `from_json` of a gap wall. The verifier's evidence sits under this unit's verify
record.

## The ask

Make the transition-day answers match Spark, in three parts:

- `unix_timestamp` (and `to_unix_timestamp`) of a wall clock inside a gap shifts forward as Spark
  does.
- A gap wall cast to `TIMESTAMP_NTZ` and `from_json` of a gap wall answer Spark. (An NTZ cast
  should not consult the session zone.)
- `months_between` and interval arithmetic read elapsed time on transition days.

The ledger's grid does not show a residue cell for `to_unix_timestamp` (R-4 names only
`unix_timestamp`). Step 0 measures whether `to_unix_timestamp` of a gap wall differs from Spark
before any code changes. If it does not, the card drops it from the ask and says so.

## Out of scope

- `from_utc_timestamp` and `to_utc_timestamp`: the upstream kernel, carried by the ledger's C-012
  to its own follow-up unit.
- The 2099 control and every answer that already matches Spark: the card changes only the cells
  it names.
- R-2 (`extract` and `date_part` read the `UTC` label) and R-3 (nanosecond range): not horizon
  defects, not carded here.

## Gates

- The verifier's 1,208 cells after 2099 and the ledger's 20 R-4 cells at 2099 answer Spark on the
  27-zone grid and on the unit's grid.
- No cell outside those classes changes its answer. The grid diff shows it.
- The residue of ZONE-HORIZON-RENDER-1 (832 cells) loses the R-4 cells and gains none.
- Each pin fails for its reason under a mutation, as the ledger's C-014 requires.
- An Opus verifier on the product PR.

## Measured 2026-12-05 and 2026-12-06: whole days and months go the other way

Spark 4.1.2 against the v1.5.8 wheel (2026-12-05) and the v1.5.9 product (2026-12-06, the same answers), session zone
America/New_York, ANSI on. 16 of 22 cells differ.

| Expression | Spark 4.1.2 | RePark 1.5.9 |
|---|---|---|
| `TIMESTAMP'2024-03-09 12:00:00' + INTERVAL '1' DAY` | `2024-03-10 12:00:00` | `2024-03-10 13:00:00` |
| the same `+ INTERVAL '24' HOUR` | `12:00:00` | `13:00:00` |
| the same `+ INTERVAL '25' HOUR` | `13:00:00` | `14:00:00` |
| the same `+ make_dt_interval(1)` and `+ make_interval(0, 0, 0, 1)` | `12:00:00` | `13:00:00` |
| `TIMESTAMP'2024-02-10 12:00:00' + INTERVAL '1' MONTH` | `2024-03-10 12:00:00` | `2024-03-10 13:00:00` |
| `TIMESTAMP'2024-03-10 12:00:00' - INTERVAL '1' DAY` | `2024-03-09 12:00:00` | `2024-03-09 11:00:00` |
| `TIMESTAMP'2024-11-02 12:00:00' + INTERVAL '1' DAY` | `2024-11-03 12:00:00` | `2024-11-03 11:00:00` |
| timestamp minus timestamp across the March change | `INTERVAL '1 00:00:00' DAY TO SECOND` | 23 hours, in Arrow's text |
| timestamp minus timestamp across the November change | `INTERVAL '1 00:00:00' DAY TO SECOND` | 1 day 1 hour, in Arrow's text |
| `sequence` of timestamps by `INTERVAL 1 DAY` over three days | 3 local-time elements | 2 elements, UTC text |
| `DATE'2024-03-09' + INTERVAL '24' HOUR` | a timestamp | a date |
| `+ INTERVAL '23' HOUR`, `+ INTERVAL '1' HOUR` over the gap, `make_interval` of 24 hours | equal | equal |
| `DATE + INTERVAL '1' DAY`, `sequence` of dates by `INTERVAL 1 DAY` | equal | equal |

**Spark's rule.** Whole days and months are added on the wall clock, and the remainder as elapsed time. Timestamp
subtraction compares wall clocks. RePark adds elapsed time throughout.

**What this changes in this card.** "The defects" above says RePark reads the wall clock where Spark reads elapsed
time. For whole days and months it is the reverse: RePark is the elapsed one. `months_between` and the
`unix_timestamp` cells were not measured again here. Measure before a build starts from this card. An interval unit
needs a zone-aware add: a day is not a fixed 86,400 seconds.

**Reach.** The owner's workload holds no timestamp plus interval; its date arithmetic is on dates, which is equal.
So this is outside the label.

## Pointers

- The ZONE-HORIZON-RENDER-1 ledger: C-016, R-4, R-5 and fold 1 finding 3.
- The ZONE-HORIZON-RENDER-1 card: [zone-horizon-render-1-card-2026-10-07.md](zone-horizon-render-1-card-2026-10-07.md).
- The shared helper: `crates/repark-common/src/zone_horizon.rs`.
- The residue and oracle fixtures: `python/repark/tests/timestamps/zone_horizon_render_1_residue.json` and
  `python/repark/tests/timestamps/zone_horizon_render_1_spark_oracle.json`.
- The residue check that names the classes: `python/repark/tests/timestamps/test_zone_horizon_render_1.py`
  (`test_every_residue_cell_is_explained`).
