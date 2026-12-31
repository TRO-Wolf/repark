# SPARK-DOOR-ADDITION-CHAIN-PLANNING-1 — planning `SELECT a + a + … FROM t` grows exponentially with the number of terms on the Spark door

**Rating: proposed S3 (the orchestrator's proposal: a cost with every answer right; the review gives no rating; not
rated by the owner).** At 24 terms the statement does not finish in 60 s; Spark's planning time was not measured.
The column's name is not the cause by these cells: the 16-term statement takes 10.4 s on the head wheel of #1744,
whose name is the 91-character `(((a + a) …` text, and 17.3 s with an alias of one character
(`deep2-head-rel.json` of the review's kit).

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`). **Found by:** the review of #1744 at
`8973fac78`, section 1, "Older than this pull request" (`review/1744-8973fac78.md` in the orchestrator's plan folder),
on release wheels of `staging` `b5bd48763` and of #1744's head alike: one fresh process per statement, a 60 s limit,
wall times recorded as bounds, not as a timing. **Measured:** the values again on 2026-12-31 by the records agent on
the CI wheel of `staging` `b305724ef` (8 terms) and on Spark 4.1.2 live (8, 24 and 100 terms); no time taken. Raw
outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A view `t` with a column `a`; the statement `SELECT a + a + … + a FROM t` with `n` terms.

| `n` | the review, `staging` `b5bd48763` release wheel | Spark 4.1.2 (2026-12-31) |
|---|---|---|
| 4, 8 | answers, about 0.5 s a process | 8: answers |
| 16 | answers, about 10.7 s | — |
| 24 | no answer within 60 s | answers (`a` = 1, 2, 3 gives 24, 48, 72) |
| 100 | no answer within 180 s | answers (100, 200, 300) |

- The same with an alias (`… AS x`; 16 terms about 17.3 s), with `spark.sql.ansi.enabled=false`, and through
  `selectExpr` (the review). Chains of `AND` and of `||` answer at 1,000 terms and stop at 3,000.
- On 2026-12-31 the 8-term chain answers `8, 16, 24` over `a` = 1, 2, 3 on `staging` `b305724ef`, as Spark.
- The review searched the register for "exponential", "left-deep", "addition chain" and "planning time": no entry.
  This seat found no card either; [CONCAT-NESTED-MEMORY-1](../concat-nested-memory-1-card-2026-10-01.md) (nested
  `F.concat` grows memory) and [CASE-NEST-DEPTH-1](../case-nest-depth-1-card-2026-11-16.md) (a parse depth of `CASE`)
  are neighbours, not this shape.

## Cause

Not traced. The default column name repeats the whole qualified expression (93 characters at 4 terms, 381 at 16, in
the review's outputs); whether naming, the analyzer or the optimizer grows exponentially is not measured.

## Repair

First a profile of one 16-term statement by phase (parse, name, analyze, optimize, plan). Proof: 24 and 100 terms
answer as Spark, and an `n`-term chain plans in time that grows no faster than `n` squared.

Up: [map.md](map.md).
