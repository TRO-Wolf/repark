# Card TEMP-VIEW-OVER-CDF-VIEW-1: a SQL temp view over a `createDataFrame` view raises `TABLE_OR_VIEW_NOT_FOUND` on the internal `__repark_cdf_...` name

**Date:** 2026-11-16. **Filed by:** the records clerk (`claude-haiku-5-5`), from item 5 of section 6 of the step 0 sketch of CAST-LITERAL-UNWRAP-1, [sketch.md](../../wo/cast-literal-unwrap-1/sketch.md). The owner ruled on 2026-11-16, about 16:25, verbatim: "adopt Fable's, run the string-cast sizing", which adopted the four side cards.

**Status:** filed 2026-11-16, not dispatched. **Severity: S2**, a refusal of an ordinary view chain, not label-blocking (the step 0 default, adopted with the side cards).

## Measured

On the Spark door, in both ANSI modes:

- `CREATE OR REPLACE TEMP VIEW w AS SELECT id, CAST(c AS INT) AS k FROM <createDataFrame view>`, then `SELECT ... FROM w`, raises `TABLE_OR_VIEW_NOT_FOUND`, naming the internal `__repark_cdf_...` view.
- Spark answers the same chain.
- Over a `range`, a Parquet view or a plain SQL view, the same chain answers on main.

The critic's s16 was re-measured at step 0.

## Coverage

A search of `task/roadmap` for `__repark_cdf_` finds four files. Two are not about this failure: [roadmap-intake-2026-08-21.md](roadmap-intake-2026-08-21.md) (the duplicated qualified-field schema name) and [overnight-report-2026-09-12-run9.md](overnight-report-2026-09-12-run9.md) (the goldens store the trailing field). The fourth is the map. The one card that names the internal view is [TEMP-VIEW-SURFACE-LEADS-1](temp-view-surface-leads-1-card-2026-10-29.md): lead 1, where `SHOW VIEWS` lists those internal names. That card does not cover a failed resolution, so this card is needed.

## Append (2026-12-24): the chain answers until Python collects the frame

Measured by the orchestrator (`claude-fable-5-2`) on a release build of `staging` `72c87ec10`, after measuring unit OPT1 met it:

- `frame = spark.createDataFrame([(1,), (2,)], "i INT")`, `frame.createOrReplaceTempView("cdf_v")`, then `CREATE OR REPLACE TEMP VIEW over_v AS SELECT i + 1 AS j FROM cdf_v`: while `frame` is alive, `SELECT * FROM over_v` answers `(2), (3)`.
- After `del frame` and a collection, `SELECT * FROM cdf_v` still answers `(1), (2)`, and `SELECT * FROM over_v` raises `TABLE_OR_VIEW_NOT_FOUND` naming `__repark_cdf_...`.

By these two results the temp view keeps its rows, and the view over it holds only the hidden name, which goes with the Python object. The code was not traced.

## Append (2026-12-31): a cached frame's view answers while the frame lives, and the review of #1744 met the collected case

Measured by the records agent (`claude-opus-5-5`) on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live; raw outputs are outside the tree. From the draft update of the records clerk (`claude-sonnet-5-5`) of 2026-12-28 (finding R5 of the review of #1735,
`review/1735-96d719f7d.md`, and unit NG1, `handback/ng1.md`, "What is left", both in the orchestrator's plan
folder), with the item `write.w14` of the review of #1744 at `8973fac78` (`review/1744-8973fac78.md`, section 1).

- A frame `createDataFrame([(1,), (2,)], "i INT").cache()`, held, counted and registered as `cached_v`, then
  `CREATE OR REPLACE TEMP VIEW over_c AS SELECT i + 1 AS j FROM cached_v`: `SELECT * FROM over_c` and
  `spark.table("over_c")` answer `(2), (3)`, as Spark. The review of #1735 met `TABLE_OR_VIEW_NOT_FOUND
  __repark_cdf_…` with a cached-frame body; whether its frame was alive is not recorded.
- `createDataFrame([(1, "a", 2)], "k INT, s STRING, a INT").createOrReplaceTempView("t14")` with the frame not held, a
  collection, then `CREATE OR REPLACE TEMP VIEW tv14 AS SELECT k, upper(s), a + 1 FROM t14`: `spark.table("tv14")`
  and `SELECT * FROM tv14` both refuse `[TABLE_OR_VIEW_NOT_FOUND] The table or view __repark_cdf_<hex> cannot be
  found`; Spark answers `(1, 'A', 3)`. This is the case of this card's append of 2026-12-24, and NG1's "cannot be
  read at all, by SQL or `table()`".

Up: [map.md](map.md).
