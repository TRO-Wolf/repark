# map — repark-error/src/stack

Notes on "Enough stack for deep work" (unit T2). The crate's contract is in [../../map.md](../../map.md).
Tests: `tests.rs` here. The measurements are summarized below.

| Public item (`repark_error::stack::`) | What it is |
|---|---|
| `PLAN_NESTING_LIMIT` | 4,096: the deepest a plan may nest, counted in groups of its stored text (`(` and `[`) |
| `with_depth(depth, work)` | Runs `work` on the caller's stack, or on a scoped thread sized for `depth`; returns its result |
| `stack_for(depth)` | The stack that thread gets: `depth × LEVEL_BUDGET + 256 KiB` |
| `LEVEL_BUDGET`, `CALLER_DEPTH` | 16 KiB per level; work 64 levels deep or less stays on the caller's stack |

```rust
use repark_error::{Error, stack::{PLAN_NESTING_LIMIT, with_depth}};
fn validate(plan: &Plan) -> Result<(), Error> {
    with_depth(PLAN_NESTING_LIMIT, || validate_on_this_stack(plan))?
}
```

A pass that knows a smaller depth (a reader that has measured its text) passes that depth and stays on the
caller's stack when it is 64 or less.

- **The limit and how it was chosen.** The parser's deepest tree is about 1,900 groups: 1,898 nested `NOT`s,
  minus signs or `+` links, or `ARRAY<`s, and each unit of `DEPTH_LIMIT` adds at most one group. The limit is
  more than twice that, which leaves room for the casts, aliases and projections the analyzer adds.
  `repark-parser-spark`'s `the_parser_limit_stays_below_half_the_plan_limit` keeps the two from drifting apart.
  The plan spec's stored-form bound is this constant.
- **The budget.** The deepest frames, per level in a debug build on 2 MiB, for an expression, relation and
  statement chain:
  - reader: 4.5, 7.5 and 7.9 KB;
  - writer: 0.7, 1.4 and 0.7 KB;
  - derived `Clone` and `PartialEq`: 2.1, 6.4 and 5.4 KB;
  - `Debug`: 1.2, 2.3 and 1.7 KB;
  - `Drop`: below 128 B (16,384 levels fit).

  16 KiB is twice the worst of these, so a plan at the limit gets 64.25 MiB and uses at most 32 MB.
  `a_level_of_twelve_kilobytes_fits_the_budget` holds the margin.
- **The threshold.** At 64 levels and 7.9 KB, work on the caller's stack uses at most 506 KB, a quarter of an
  ordinary 2 MiB thread.
- **Cost.** About 13 ns on the caller's stack, and about 116 µs on its own (a 64 MiB stack is too large for
  glibc's stack cache).
  - `read_value` takes the depth from the tokenizer, so a small text never pays the 116 µs.
  - `print_value` first prints with a writer that cuts off past 64 open groups (`Writer::is_cut`; a recursive
    form returns at once when it is set). Only a value deeper than that is printed again on its own stack.
  - A form that keeps the default `Text::MAX_DEPTH` is iterative (the types) and never moves.
- **Failure.** If the thread cannot be started, the result is `INTERNAL_ERROR` naming the size, never a panic.
  A `REPARK_` condition would have changed the existing assertion `repark_conditions_are_named_as_repark_own`.
  A panic inside the work resumes in the caller.
- **No state.** Both paths run the same closure, and the thread is joined before `with_depth` returns.
- **What a release build changes.** Frames are smaller, often by a factor of five to ten. The budget and the
  limit are set for a debug build, so a release build only gains margin.
- **What it does not do.** `Clone`, `PartialEq`, `Debug` and `Walk` of plan-spec nodes recurse with large frames
  and are called directly. They reach the helper only when the caller runs them through it, as the tests do.
  See the T2 hand-back.
