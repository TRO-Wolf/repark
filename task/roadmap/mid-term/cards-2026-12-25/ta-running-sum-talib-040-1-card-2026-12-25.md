# TA-RUNNING-SUM-TALIB-040-1 — `ta_stddev`, `ta_var` and the Bollinger bands keep TA-Lib 0.4.0's error after an extreme value or a NaN

**Rating: none proposed; a limitation by contract.** The functions equal their reference to the last bit, and the
reference is wrong here. Which library the functions must equal is the owner's.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit MV0.
**Measured:** 2026-12-25 by MV0 and by the orchestrator, on the third candidate (`416f7a286`) and on the 1.5.13
from PyPI, against polars-talib 0.1.5 (TA-Lib C 0.4.0), polars-talib 0.2.1 with TA-Lib 0.8.4, and exact values.
Raw outputs are outside the tree, in the orchestrator's plan folder (`results/mv0`, `results/ta-after-spike`).

**Status:** recorded; nothing is changed. The crate's contract is equality with TA-Lib C 0.4.0, "the binary the
pipeline's models were trained against" ([crates/repark-ta/map.md](../../../../crates/repark-ta/map.md)).

## Finding

TA-Lib 0.4.0 computes a moving standard deviation and variance from running sums and takes away the value that
leaves the window. RePark's ports do the same, bit for bit: seven functions equal polars-talib 0.1.5 on all
44,100 values of MV0's comparison.

Over 20 values around 1.7 with one value of 1e9 among them, windows of 5 rows, in the ten windows after the
large value has left:

| | `ta_stddev` | `ta_var` |
|---|---|---|
| exact | 0.14142135623730948 | 0.01999999999999999 |
| RePark, candidate and 1.5.13 | 0.0 | −2.4399999999999995 |
| polars-talib 0.1.5 | 0.0 | −2.4399999999999995 |
| polars-talib 0.2.1 with TA-Lib 0.8.4 | 0.14142135623730948 | 0.01999999999999999 |

After a NaN in the series RePark and polars-talib 0.1.5 answer NaN on every later row. The newer library answers
NaN on the ten windows of that series too; on MV0's longer series it answers NaN for 59 rows and is right after
them. MV0 found the same residue in `ta_bbands_upper`, which equals the middle band after the large value
(1.7359999780654907 where the exact value is 1.9714909764725603). A column that is flat from its first row is
right in every engine.

Ordinary prices do not trigger it. It takes a value many orders of magnitude larger than its neighbours, or a
NaN inside the series; every later row of that series is then affected, with no error.

## If the contract moves

Following the newer library means recording the goldens again from it and accepting other values in the rows
after such a value, which the models did not see in training. That is the owner's decision.

Up: [map.md](map.md).
