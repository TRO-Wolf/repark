# Card ICE-DECIMAL-WRITE-PRECISION-1: the Iceberg writer checks decimal precision only from column bounds, so a 39-digit value commits under `none`, `counts` and past column 100

**Date:** 2026-11-17. **Filed by:** the records clerk (`claude-haiku-5-5`), from the SUM-DEC-I128WRAP-1 step 0 revision (PR #1357, head `2f63e2c7`), under the owner's ruling "defaults on both" (about 23:05, later the same evening; [rulings](../../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-17.md), later section).

**Status:** fixed on the fork lane, 2026-12-01, not merged: RePark branch `fix/ice-decimal-write-precision-1`, fork branch `fix/pre-epoch-day-decimal-precision` at `4388b8b9` (one pin bump with PRE-EPOCH-DAY-PARTITION-1). Evidence: [task/wo/pre-epoch-day-partition-1/](../../../wo/pre-epoch-day-partition-1/).

**Severity: S1, label-blocking until the writer checks each value** (owner, 2026-11-17, "defaults on both", question 5(b) of the step 0). The critic's alternative, S2 and not label-blocking once SUM-DEC-I128WRAP-1 lands, was not adopted.

## Finding

The fork's Iceberg writer checks decimal precision only from the column's min and max statistics. Under `write.metadata.metrics.default` set to `none` or `counts` the bounds are not kept, so the check never runs. On a table past 100 columns with default properties, the column past the 100th gets no bounds either. RePark then commits values that do not fit a `decimal(38,s)` column. Spark 4.1.2 cannot read such a table: every scan that touches a bad row fails with `NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION`, with its ANSI on and off alike. A filter to a good row and `count(*)` still answer.

## Cells

Measured by the sum step 0 revision on main `6f80793b` against Spark 4.1.2, in both ANSI modes. Committed 39-digit values, 14 Iceberg statements (both modes):

- `ice/{insert,ctas,merge_cow,merge_mor}/metrics_{none,counts}/c38_0` (8);
- `ice/{insert,ctas}/metrics_{none,counts}/c38_38` (4);
- `ice/{ctas,insert}/wide101/c38_0` (2): a 101-column table with default properties. The 100-column and `full` controls refuse.

The critic measured the same class with `INSERT … SELECT g, sum(x)` and `CTAS` under `none` and `counts`, committing `100000000000000000000000000000000000000` and `-140282366920938463463374607431768211458` into a `decimal(38,0)` column. Spark's reads of the same tables fail on every scan of a bad row (28 of the 44 tables RePark wrote in the revision's cross-read).

Code sites, from the revision: the fork's `parquet_writer.rs:463-466`, `:480-482` and `update` `:322-351` (the check runs from bounds only); `metrics_config.rs:336-347` gives every column past the 100th `MetricsMode::None` when no default is set (read by the critic, measured by the revision for the 101-column case). Iceberg's Java writer checks every value (`DecimalUtil.toReusedFixLengthBytes`, "Cannot write value as decimal(%s,%s), too large").

## Relation

SUM-DEC-I128WRAP-1 (the `sum` route to these commits; that unit removes the `sum` producer). This card is the third, writer-side class: any other out-of-precision decimal batch would commit unchecked under `none` or `counts` and past column 100.

## Fix (proposed in the sketch, not ruled)

A per-value `Decimal128` precision check in the fork or RePark's write path: one vectorised check per decimal column per batch, with its own cost case (sum sketch §6, question 5(b)).

## Source

SUM-DEC-I128WRAP-1 step 0 sketch, §6 question 5(b); step 0 hand-back, inventory I-3; step 0 revision hand-back, items 1 and "Wrong writes, restated"; the sum critic's verdict (GAPS, step 0 `3fecb0ff`), which corrects I-3 and restates question 5. PR #1357 (head `2f63e2c7`).

**Append (2026-11-19, ruling 10):** C1 (RePark's Parquet reader accepts decimal values past the declared precision, where Spark refuses the read with `NUMERIC_VALUE_OUT_OF_RANGE`; main shares it; source `S/verify-sum/verdict.md`, "C1") is rated S2, not label-blocking, by the owner's ruling of 2026-11-19 about 01:28 UTC ([rulings](../../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-18.md), item 10). It is sized in this card's step 0 as its reader side.

## Fix (2026-12-01, fork lane, builder `claude-opus-5-5`)

**Spark's side, measured by the verifier's grid A.** Spark 4.1.2 with Iceberg 1.11.0 refuses only the 38-digit types (the Parquet source does not convert: `NUMERIC_VALUE_OUT_OF_RANGE`). It commits an out-of-precision `DECIMAL(10,2)` or `DECIMAL(18,4)` value under every metrics mode and width, then fails its own full scan.

**Design.** The fork's `ParquetWriter::write` runs a per-value check on each batch before it reaches the Parquet writer (`writer/file_writer/decimal_precision.rs`). A `decimal(p,s)` column with `p` above 18, Parquet's fixed-length path where Java's `DecimalUtil.toReusedFixLengthBytes` checks, refuses a value with more than `p` digits, at any depth, under every metrics mode and at every column position. The error is `DataInvalid => Cannot write value as decimal(p,s), too large: <value> (column <name>)`; RePark raises it as `PySparkException`, the class of main's bounds-path refusal under `full`. Precision 18 and below keeps main's bounds-only check, because Spark commits those values.

**Grid A on the head** (980 cells): 144 cells changed class, all from ACCEPTED-WHERE-SPARK-REFUSED to BOTH-REFUSED (124 `DECIMAL(38,0)`, 20 `DECIMAL(38,38)`); 0 moved onto or off EQUAL. Classes: ACCEPTED 140 (main 284), REFUSED-WHERE-SPARK-ANSWERS 214, BOTH-REFUSED 550 (main 406), EQUAL 76. The 140 still accepted are 136 `(10,2)`/`(18,4)` cells whose committed value Spark's own full scan refuses while RePark's reader answers (C1 above, S2) and four `prod.sub` ANSI-off cells where main stores `NULL` and Spark refuses (outside the unit).

**A check on every precision**, measured with that mutant on grid A: 136 cells would refuse where Spark commits, 116 `DECIMAL(10,2)` and 20 `DECIMAL(18,4)` (door 80, shape 36, width 12, prod 8). They would move to REFUSED-WHERE-SPARK-ANSWERS, the class main already has for those values under default metrics.

**Pins:** `python/repark/tests/writes/test_pre_epoch_day_partition_1.py` (the decimal cells). **Mutants:** writer check off; check on every precision.

**Out of scope (card lines, not code):** `ROUND(AVG(decimal(10,4)), 2)` puts an unscaled value past precision 15 into a batch; the ANSI-off producer differences grid A's README lists as outside the unit (`mul`, `cast_text`, `cast_double`, `cast_bigint` and `VALUES … * 10` refuse where Spark stores `NULL`; `sub` stores `NULL` where Spark refuses; `try_add` and `try_multiply` refuse; Python `Decimal('1.125')` into `DECIMAL(10,2)` refuses where Spark rounds). The check runs on the Parquet path only, not ORC or Avro.

Up: [map.md](map.md).
