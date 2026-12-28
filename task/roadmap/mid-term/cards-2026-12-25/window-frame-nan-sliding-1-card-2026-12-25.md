# WINDOW-FRAME-NAN-SLIDING-1 — a NaN that has left a moving frame stays in its sum, average and deviation

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** A wrong window value with no error on both
doors, for every row after a NaN, in a frame that moves. The published 1.5.13 has it. RG0 rated it S1, as a silent
wrong value; the class it belongs to is proposed S1 on WINDOW-MOVING-FRAME-STATE-1.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit RG0, which
swept window frames against live Spark for the repair of WINDOW-RANGE-NULL-ROW-1 (its cause O1). **Measured:**
2026-12-24 by RG0 on the third candidate, and by the orchestrator on the 1.5.13 from PyPI and on the third
candidate (`416f7a286`), against Spark 4.1.2 live. Raw outputs are outside the tree, in the orchestrator's plan
folder (`results/rg0`, `results/nan-moving-window`).

**Status:** part of it is repaired by #1719, which is open. The rest is taken over by
WINDOW-MOVING-FRAME-STATE-1, which measured the whole class and whose repair is decided.

## Finding

Over the DOUBLE values 1, NaN, 2, 3, 4 in that order, `sum(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND
CURRENT ROW)` answers 1, NaN, NaN, 5, 7 on Spark and 1, NaN, NaN, NaN, NaN on RePark. A moving frame is computed
by adding the row that enters and taking away the row that leaves, and NaN minus NaN is NaN: once a NaN has
entered, the running state never holds a number again. Spark computes each frame from its rows.

Six functions over four frames, 24 cells: **9 differ**, on the candidate and on the 1.5.13 alike. They are `sum`,
`avg` and `stddev_pop` over the three frames that move (`ROWS 1 PRECEDING` to the current row, `ROWS 1 PRECEDING`
to `1 FOLLOWING`, `RANGE 1 PRECEDING` to the current row). `min`, `max` and `count` are right, and so is every
running total (`UNBOUNDED PRECEDING` to the current row), where a NaN rightly stays.

In RG0's sweep this cause alone explains 110 of the 617 cells that differ from Spark on the Spark door and 87 of
the 472 on the native door; it also reaches the variance and the regression family.

## What #1719 repairs

For a RANGE frame that lies wholly before or wholly after the current row, RePark evaluates the frame itself
after #1719, and starts afresh when a NaN leaves. On the hosted wheel of that pull request at `366fb8084` 76 cells of this cause are left
on the Spark door and 59 on the native door, by its lane's run of RG0's kit (`results/wr1`): the frames that hold the current
row and the ROWS frames, which stay on DataFusion's path.

## Repair

Give the frames that hold the current row and the ROWS frames the same restart, at a measured price: a state
that restarts must not cost a statement without NaN more than the 3 % that an agent may trade for a right value.

Up: [map.md](map.md).
