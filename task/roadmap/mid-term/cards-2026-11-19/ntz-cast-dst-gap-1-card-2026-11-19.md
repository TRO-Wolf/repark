# Card NTZ-CAST-DST-GAP-1: a text cast to `TIMESTAMP_NTZ` moves a wall clock in a DST gap forward an hour (`02:30:00` answers `03:30:00`)

**Date:** 2026-11-19. **Filed by:** the records clerk (`claude-haiku-5-5`), under the owner's ruling of 2026-11-19 (ruling 2, item 6, about 14:00 UTC). **Source:** the Fable reply of 2026-11-19 in the agents' lessons folder (file `Fable reply — reader-parse units, cost noise and the next queue 2026-11-19.md`), §6.1, its table, its reach paragraph and its first step; §5 item 4 (the card for F2's root).

**Status:** filed 2026-11-19; not dispatched.

**Severity: S1 by class, label-blocking** (ruling 2, item 6, about 14:00 UTC: "the NTZ DST-gap cast card, S1 and label-blocking").

## Finding

**[M]** Confirmed on main `2900efde`, and it reaches Iceberg (Fable §6.1). The text is `2024-03-10 02:30:00`; Spark answers `02:30:00` in every cell.

| cell | Los Angeles | New York | UTC |
|---|---|---|---|
| `CAST('…' AS TIMESTAMP_NTZ)`, a literal | **03:30** | **03:30** | EQUAL |
| `CAST(c AS TIMESTAMP_NTZ)`, `c` a `STRING` column of an Iceberg v2 table | **03:30** | **03:30** | EQUAL |
| the same over Parquet, in SQL and through `selectExpr` | **03:30** | **03:30** | EQUAL |
| `to_timestamp_ntz(c)`; `hour(CAST(c AS TIMESTAMP_NTZ))` | **03:30**; **3** | the same | EQUAL |
| CTAS into an Iceberg table, then read back, under the zone and under UTC | **03:30** stored | **03:30** stored | — |
| the JSON reader with a `TIMESTAMP_NTZ` field | **03:30** | **03:30** | EQUAL |
| the CSV reader with a `TIMESTAMP_NTZ` field and no `TIMESTAMP` field | EQUAL | EQUAL | EQUAL |
| the typed literal `TIMESTAMP_NTZ '…'` | EQUAL | EQUAL | EQUAL |
| the overlap wall clock `2024-11-03 01:30:00`, every door above | EQUAL | EQUAL | EQUAL |

- **Silent.** The cast sits on a scalar column of a v2 table, and a write stores the moved wall clock.
- **Reach** (Fable's reading, for the owner's weighing). Only under a session zone with daylight saving, and only for a wall clock inside that zone's spring gap: one hour a year per zone. Data kept in UTC and cast under a Los Angeles session hits it for about 1 row in 8,760 if the rows are spread evenly.
- **Reading** (Fable, [R]). The fix should be small: this cast must not consult the session zone. Fable did not read the kernel.

## First step

Step 0, clerk grade (Fable §6.1): the gap hour of three zones across the doors above, plus `try_cast`, `F.col.cast`, and an `INSERT` of text into an NTZ column.

**Label (the owner, 2026-12-01, the re-rating):** not label-blocking; the S1 rating stays. Reason: [the workload re-rating](../../../wo/ice-v2-flat-aws-label-1/design/rerating-2026-12-01.md), section "Ruled".

## It reaches a `DELETE` predicate (2026-12-02, NTZ-DELETE-ZONE-SHIFT-1)

**[M]** The NTZ-DELETE-ZONE-SHIFT-1 grid writer's gap probe, main `af531fab0` against Spark 4.1.2, both ANSI modes:
`CAST`, `::` and `to_timestamp_ntz` of `2024-03-10 02:00:00` and `02:30:00` answer `03:00:00` and `03:30:00` in New
York, and `2024-03-31 02:30:00` answers `03:30:00` in Berlin; the typed literal and UTC agree. `INSERT ... VALUES`,
`INSERT ... SELECT` and `UPDATE ... SET` with the cast store `03:30`, `03:15` and `03:45` where Spark stores `02:xx`.

The shift also reaches the cast in a `DELETE` predicate. In the NTZ-DELETE-ZONE-SHIFT-1 grid it sits under 40 cells
(New York, the literal at 2024-03-10 02:00 or 02:30, copy-on-write and `hours`, five operators, both ANSI modes:
`c0687-c0696`, `c0699-c0708`, `c1589-c1598`, `c1601-c1610`), excepted by class from that unit. On that unit's head
each of the 40 removes exactly the rows its own `SELECT` twin matches (40 of 40), and every twin is an hour late
against Spark's, so they stay wrong until this card is fixed. The rating is unchanged.

## Append (2026-12-31): in a session built with `TIMESTAMP_NTZ` the SQL door moves the gap wall

Measured by the records agent (`claude-opus-5-5`) on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live; raw outputs are outside the tree. From the draft update of the closing round of #1716, after finding R1 of the review of #1716 at `146db4427`
(`review/1716-146db4427.md` in the orchestrator's plan folder).

- Session built with `spark.sql.timestampType=TIMESTAMP_NTZ` (Spark: set at run time), zone America/New_York,
  `s = '2024-03-10 02:30:00'`: `SELECT rid, CAST(s AS TIMESTAMP_NTZ) AS v FROM strs` answers `2024-03-10 03:30:00`
  (`timestamp_ntz`), where Spark answers `2024-03-10 02:30:00`.
- The review's roads in a built session (the SQL door, `selectExpr`, `Column.cast`, a SQL view read by a frame, and a
  stored `VALUES` insert into a `TIMESTAMP_NTZ` column) gave 03:30 on `staging` `7510a01e2` and on #1716's head where
  Spark gives 02:30; `F.expr` gives 02:30 on the head. In the default session the SQL door gives 02:30. The pin of
  #1445 holds Spark's own 03:30 for a mixed LTZ and NTZ `VALUES` column, which RePark reaches through two compensating
  wrongs.
- The review of #1716 rates this reach (its R1) S0 as wrong stored data in a built session; the card's S1 is the
  owner's (ruling of 2026-11-19) and stands until the owner rates the reach.
- First step: type a mixed LTZ and NTZ `VALUES` column as `TIMESTAMP_LTZ`, as Spark does, then route the SQL door's NTZ
  string arm to the wall grammar and record the #1445 pin's neighbours again.

Up: [map.md](map.md).
