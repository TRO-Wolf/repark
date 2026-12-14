# map — repark-error/src/stack

Notes on "Enough stack for deep work" (unit T2). The crate's contract is in [../../CONTRACT.md](../../CONTRACT.md).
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
  `with_depth` and `moved` give each thread they start the name of the thread that starts it, when it has one.
- **What a release build changes.** Frames are smaller, often by a factor of five to ten. The budget and the
  limit are set for a debug build, so a release build only gains margin.

**Nodes that are safe by themselves (unit T3).**

**The rule.** A plan node type never derives `Clone`, `PartialEq`, `Debug` or `Hash`. Each of those calls a
form that carries a `Depth`, takes `depth.next()` at every node level, and calls itself again through `moved`
(`moved_fmt` for `Debug`) when no level is left. So work moves to a fresh stack after `NODE_LEVELS` (128)
levels on the caller's stack and then gets `HOP_LEVELS` (8,192) levels on a `hop_stack()` of 64.25 MiB. A walk over a plan uses an explicit stack, and the
stored form goes through `print_value` and `read_value`. With these, no call site wraps anything, and a plan
up to the limit is cloned, compared, printed, walked and dropped from a 2 MiB thread.

| Item (`repark_error::stack::`) | What it is |
|---|---|
| `Depth`, `Depth::START`, `Depth::left` | The levels still allowed on the current stack; `START` is `NODE_LEVELS` |
| `Depth::next` | One level less, or `None` when the current stack is spent |
| `moved(work)`, `moved_fmt(f, &work)` | Runs `work` on a fresh stack with `HOP_LEVELS`; for `Debug` it formats to a `String` with the same `#` flag, byte for byte the same |
| `descend`, `descend_fmt` | `next`, then `moved` when spent, in one call (the closure costs a call per level, so the macros use `next`) |
| `Deep`, `At`, `Fields`; `deep_leaf!`, `deep_entry!`, `deep_struct!`, `deep_enum!` | The node machinery (T3b), below |
| `exhausted(size)`, `hop_stack()` | A failed thread start, handled as a failed allocation; the stack a move gets |

**Shared since T3b.** The machinery is here, once (`node.rs`), and both plan crates use it. The public items:

- the trait `Deep` (`clone_at`, `eq_at`, `debug_at`), with `At`, the `Debug` wrapper, and `Fields`, the
  tuple comparison behind `PartialEq`;
- impls for `bool`, `i32`, `i64`, `u32`, `u64`, `f64`, `char`, `String`, `Box`, `Option` and `Vec`;
- the exported macros `deep_leaf!`, `deep_entry!`, `deep_struct!` and `deep_enum!`.

`repark-types` gives `DataType`, `Scalar`, `Metadata`, `MetadataValue`, `Field`, `Schema` and `Collation`
their leaf impls (they are safe at any depth by their own explicit stacks). A crate that depends only on
`repark-error` and `repark-types` writes this, compiled as `tests/example.rs` here (`rustfmt::skip` keeps it
as written):

```rust
pub struct Leaf { pub value: i64 }
deep_struct!(Leaf { value });
pub enum Node { Leaf(Leaf), Not(Box<Node>) }
deep_enum!(Node { Leaf(leaf), Not(inner) });
impl Text for Node {
    const MAX_DEPTH: usize = PLAN_NESTING_LIMIT;
    fn write(&self, w: &mut Writer) {
        if w.is_cut() { return; }
        match self { Node::Leaf(leaf) => leaf.value.write(w), Node::Not(inner) => { w.open("Not"); inner.write(w); w.close(); } }
    }
    fn read(r: &mut Reader) -> Result<Self, Error> {
        if r.peek_tag().is_none() { return Ok(Node::Leaf(Leaf { value: i64::read(r)? })); }
        r.open("Not")?; let inner = Node::read(r)?; r.close()?; Ok(Node::Not(Box::new(inner)))
    }
}
```

- The `use` lines are `repark_error::{Error, deep_enum, deep_struct}`, `repark_error::stack::PLAN_NESTING_LIMIT`
  and `repark_error::text::{Reader, Text, Writer}`.
- Every field type implements `Deep`. A crate's own plain value type goes in `repark_error::deep_leaf!`.
- A recursive `write` returns at once when the writer is cut.
- A walker is the crate's own, an explicit stack like the plan spec's `Walk::step`.
- `a_node_type_from_the_exported_macros_is_safe_at_the_limit` takes `Node` to 4,096 groups on a 2 MiB
  thread: it prints, reads back, clones, compares (equal, then unequal), `Debug`-prints and drops it, and
  refuses one level past.
- **A failed thread start.** `Clone`, `PartialEq` and `Debug` cannot return an error. A failed start is a
  failed allocation of the stack, and like `Box::new` it aborts through `handle_alloc_error` with the size. A
  tree within the limit moves at most once, so this can only happen at that first move. `print_value` does
  the same; before T3 it printed on the caller's stack instead.
- **Frames measured with the move off**, chain levels on 2 MiB (expression, relation, statement):
  - `clone`: 882, 319 and 366;
  - `==`: 1,302, 663 and 913;
  - `Debug`: 678, 366 and 507.

  The worst is 3.3 KB per node level. `NODE_BUDGET` (8 KiB) is 2.4 times that, and 128 levels use at most
  422 KB of the caller's stack.
- `Hash`: a node that needs it gets a depth-carrying `hash_at` the same way, never a derive.
- **Cost**, on 21,000 generated trees in a debug build (`generated_trees_clone_and_compare`), best of three
  rounds, standalone:
  - `clone`: 113 ms against the derive's 104 to 113 ms.
  - `==`: 110 to 122 ms against 70 to 88 ms. Each leaf field and each variant costs one call more than the
    derive at opt-level 0. A release build inlines those calls, but that was not measured.
