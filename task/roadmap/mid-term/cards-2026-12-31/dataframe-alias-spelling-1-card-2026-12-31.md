# DATAFRAME-ALIAS-SPELLING-1 — `DataFrame.alias` refuses 9 of 13 spellings that Spark accepts

**Rating: proposed S3 (the records agent's proposal for the orchestrator; the review rates only the description's
omission, S4; not rated by the owner).** An error on uncommon alias spellings, with no wrong answer.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** the review of #1740 at `78bb1b016` (`review/1740-78bb1b016.md` in the
orchestrator's plan folder, section 1 item 4, F2 (e), section 5) and unit AL1 (`handback/al1.md`, decision 5,
"recorded, not changed"). **Measured:** by the review on `staging` `dfeda8855` and the head of #1740; again on
2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live. Raw outputs are
outside the tree.

**Status:** open, not dispatched.

## Finding

`spark.range(2).alias(s).collect()` for 13 spellings, on 2026-12-31:

| spellings | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `'a b'`, `'a.b'`, `'1x'`, ``'`x`'``, `'x-y'`, `'été'`, ``'a`b'`` | answers 2 rows | `AnalysisException: DataFrame.alias requires a bare SQL identifier, got '…'` |
| `''`, `' '` | answers 2 rows | `PySparkTypeError: alias must be a non-empty str, got '…'` |
| `'select'`, `'y '`, `'Y'`, `'_x'` | answers 2 rows | answers 2 rows |

So 9 of 13 refuse where Spark builds all 13, as the review counted. By AL1's hand-back, Spark then needs backticks in a
qualified `F.col` where the alias holds a dot or a backtick or is empty; that was not run today.

## Repair

Accept every spelling Spark accepts, unless a ruling keeps some refused, and resolve a qualified `F.col` over each as
Spark does. Whether `'y '` keeps its stripped name is open.

## Related records

- [TEMP-VIEW-NAME-VALIDATION-1](../temp-view-name-validation-1-card-2026-10-30.md): the names a temporary view may take.

Up: [map.md](map.md).
