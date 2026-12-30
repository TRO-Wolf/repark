# map — repark-core/src/session/df_guards/distinct_window

## Purpose

The guard that refuses a DISTINCT window aggregate DataFusion would answer wrong. `DistinctWindowGuard`
(`distinct_window_guard`) is an analyzer rule. `insert_before_sliding_rescan` seats it right before
`sliding_frame_rescan` in the list `../../df_guards.rs` builds, and returns an internal error when that rule is absent.

## Design

- **The refused shapes** (`refusal` in `mod.rs`). Every DISTINCT window function named in `IGNORES_DISTINCT`
  (the `regr_*` family, `corr`, `covar_pop`, `covar_samp`, `nth_value`, `approx_percentile_cont`) is refused on every
  frame, since DataFusion computes it over every row and ignores DISTINCT. `sum`, `min`, `percentile_cont`, and
  `count` with two or more arguments are refused on a frame that is not whole. A frame is whole when both bounds are
  unbounded. `max` with a FILTER is refused on a frame that is not whole, because its moving state keeps a value the
  filter excludes. Every other DISTINCT window call is left alone.
- **The message.** The error is `NotImplemented` with the text `{name}(DISTINCT ...) OVER (... {frame}) is refused:
  {reason}`. `written_name` gives the name as the plan's alias wrote it (`covar` for `covar_samp`) when the output
  alias carries one, else the canonical name. `frame_text` prints the frame units and both bounds in SQL form, and
  `interval_text` writes an interval offset as SQL writes it (`INTERVAL '2' DAY`, `INTERVAL '1.5' SECOND`).
- **Subqueries.** The rule walks with `apply_with_subqueries`, so a window in a subquery, a CTE or a scalar
  subquery is checked too.

## Contents

- [mod.rs](mod.rs) — `DistinctWindowGuard`, `insert_before_sliding_rescan`, `refusal`, the message builders
  (`refused`, `written_name`, `frame_text`, `bound_text`, `offset_text`, `interval_text`).
- [tests.rs](tests.rs) — `#[cfg(test)] mod tests;` in `mod.rs`, on a core session over a twelve-row table `t`
  (`i`, `g`, `o`, `v`, `w`, `dt`): the refused shapes name their function and frame, and the whole partition answers;
  `count`, `max` and `avg` DISTINCT over a moving frame keep their answers; a growing frame that the planner reverses
  into a sliding one refuses; `count` with two DISTINCT arguments, `percentile_cont` and `quantile_cont` refuse on a
  moving frame; the written name (`covar`) and interval offsets print as SQL; the guard sits right before
  `sliding_frame_rescan`.

Up: [../map.md](../map.md).
