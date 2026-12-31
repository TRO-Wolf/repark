# NVL-TIMESTAMP-STRING-TYPE-1 — `nvl` and `ifnull` of two `TIMESTAMP_NTZ` values answer a string in a built session where Spark answers `timestamp_ntz`

**Rating: proposed S2 (the records agent's proposal for the orchestrator; the hand-back rates nothing; not rated by
the owner).** A wrong type, silent, in a session built with a non-default setting; a CTAS stores the string.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** unit NG5, the proof round of #1736 (`handback/ng5.md` in the
orchestrator's plan folder, "For the owner"), "a card candidate, not touched". **Measured:** by NG5 on `staging`
`14c15808a`; again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2
live. Raw outputs are outside the tree.

**Status:** open, not dispatched; NG5 recommends lifting decision 6 of #1736 for built sessions, which is the
owner's to rule.

## Finding

Session built with `spark.sql.timestampType=TIMESTAMP_NTZ` (Spark: set at run time), zone America/New_York:

| statement | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `SELECT nvl(TIMESTAMP_NTZ '2024-01-01 00:00:00', TIMESTAMP_NTZ '1900-01-01 00:00:00') AS k` | `k: timestamp_ntz`, `2024-01-01 00:00:00` | `k: string`, `'2024-01-01 00:00:00'` |
| the same with `ifnull` | `timestamp_ntz` | `string` |

NG5's cost of decision 6 against #1736's third head: 80 built cells of its `df` kit (statements 298, 322, 323, 334,
and the CTAS statements 395, 407, 413 and 419, × 5 zones × ANSI; 40 of the 80 are stored tables), which the third head
answered and stored as Spark.

## Related records

- [NVL-TYPE-COERCION-2](../nvl-type-coercion-2-card-2026-10-02.md): the `nvl` family typed per ANSI mode, other
  operand types.
- [FEXPR-LITERAL-ANSI-CONTEXT-1](../cards-2026-11-30/fexpr-literal-ansi-context-1-card-2026-12-01.md): `nvl` of a
  timestamp beside timestamp text through `F.expr`.

Up: [map.md](map.md).
