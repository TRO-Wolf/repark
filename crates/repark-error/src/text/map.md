# map — repark-error/src/text

Notes on the stored text form's machinery. The crate's contract is in [../../map.md](../../map.md).

**The stored text form (unit T1).** Moved here from the plan spec, byte for byte; its grammar is in
[the plan spec's notes](../../../repark-plan-spec/map.md#notes-for-the-next-unit) ("The printed form"). A value prints
as one tree; a group that does not fit in 100 characters breaks at its `:field` labels.

| Public item (`repark_error::text::`) | What it is |
|---|---|
| `Text` | `write(&self, &mut Writer)`, `read(&mut Reader) -> Result<Self, Error>`, `const MAX_DEPTH` (default `MAX_DEPTH`) |
| `Writer` | `new`, `atom`, `string`, `open(tag)`, `open_list`, `field(name)`, `close`, `finish` |
| `Reader` | `peek`, `peek_tag`, `atom`, `string`, `open`, `open_any`, `close`, `field`, `expect`, `is_none`, `list_end`, `error` |
| `Token` | `Open`, `Close`, `ListOpen`, `ListClose`, `Str`, `Atom` |
| `print_value`, `read_value` | One value to text; text to one value, refusing text after it |
| `MAX_DEPTH` | 65,536: no stored text nests `(` and `[` deeper |
| `Text` impls | `bool`, `i32`, `i64`, `u32`, `u64`, `f64`, `char`, `String`, `Option`, `Vec`, `Box`, `Span` (`@START-STOP/LINE:COLUMN`) |

```rust
use repark_error::{Error, text::{Reader, Text, Writer, print_value}};
struct Limit { rows: u64, label: Option<String> }
impl Text for Limit {
    const MAX_DEPTH: usize = repark_error::stack::PLAN_NESTING_LIMIT;
    fn write(&self, w: &mut Writer) {
        w.open("Limit"); w.field("rows"); self.rows.write(w); w.field("label"); self.label.write(w); w.close();
    }
    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("Limit")?; r.field("rows")?; let rows = u64::read(r)?;
        r.field("label")?; let label = Option::read(r)?; r.close()?; Ok(Self { rows, label })
    }
}
assert_eq!(print_value(&Limit { rows: 5, label: None }), "(Limit :rows 5 :label -)\n");
```

- **The bound.** The tokenizer refuses a text nested past `T::MAX_DEPTH` groups (never past `MAX_DEPTH`). A form whose
  `read` or `write` calls itself for each group states a bound its recursion fits on a 2 MiB stack in a debug
  build, or run through `stack::with_depth` (the plan spec: `PLAN_NESTING_LIMIT`, 4,096 since T2); a form read and written with an explicit stack keeps the default (the types).
  `Option`, `Vec` and `Box` take their item's bound. The printer and the drop of its tree use explicit stacks.
- **Errors.** `Error::internal("stored text, line L, column C: …")`, both counted from 1 in characters; a
  constructor's refusal is kept as the cause. Nothing a reader is given makes it panic or allocate more than the
  text's own size.
- **Deep values (unit T2).** `read_value` and `print_value` run a form whose `MAX_DEPTH` is below the default
  through `stack::with_depth` ([../stack/map.md](../stack/map.md)). `read_value` passes the depth the tokenizer
  measured. `print_value` first prints with a writer cut at 64 open groups (`Writer::is_cut`, which a recursive
  form checks before it writes), then prints again at the form's bound only if the writer was cut. `Text` now
  requires `Send + Sync`, so the work can move to another thread. A text past the bound is refused with "nested
  deeper than the limit of N groups" and its line and column.
