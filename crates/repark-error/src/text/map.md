# map — repark-error/src/text

Notes on the stored text form's machinery. The crate's contract is in [../../CONTRACT.md](../../CONTRACT.md).

**The stored text form (unit T1).** Moved here from the plan spec, byte for byte; its grammar is in
[the plan spec's notes](../../../repark-plan-spec/map.md#notes-for-the-next-unit) ("The printed form"). A value is written as a flat log of tokens and laid out from it; a group that does not fit in 100 characters breaks at its `:field` labels.

| Public item (`repark_error::text::`) | What it is |
|---|---|
| `Text` | `write(&self, &mut Writer)`, `read(&mut Reader) -> Result<Self, Error>`, `const MAX_DEPTH` (default `MAX_DEPTH`) |
| `Writer` | `new`, `atom`, `string`, `open(tag)`, `open_list`, `field(name)`, `close`, `reserve(bytes)`, `is_over`, `finish` (a `Result`: refuses a text past `MAX_TEXT_BYTES`) |
| `Reader` | `peek`, `peek_tag`, `atom`, `string`, `open`, `open_any`, `close`, `field`, `expect`, `is_none`, `list_end`, `error` |
| `Token` | `Open`, `Close`, `ListOpen`, `ListClose`, `Str`, `Atom` |
| `print_value`, `read_value` | One value to text (a `Result`: a text past `MAX_TEXT_BYTES` is refused before it is laid out); text to one value, refusing text after it |
| `MAX_DEPTH` | 65,536: no stored text nests `(` and `[` deeper |
| `MAX_TEXT_BYTES` | 2^28 (256 MiB): no stored text is longer; the reader refuses a longer text (unit T4) and the writer refuses to write one (F2 fix round 3) |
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
assert_eq!(print_value(&Limit { rows: 5, label: None })?, "(Limit :rows 5 :label -)\n");
```

- **The bound.** The tokenizer refuses a text nested past `T::MAX_DEPTH` groups (never past `MAX_DEPTH`). A form whose
  `read` or `write` calls itself for each group states a bound its recursion fits on a 2 MiB stack in a debug
  build, or run through `stack::with_depth` (the plan spec: `PLAN_NESTING_LIMIT`, 4,096 since T2); a form read and written with an explicit stack keeps the default (the types).
  `Option`, `Vec` and `Box` take their item's bound. The writer keeps no tree: it lays the text out from its token log with one stack of open groups.
- **Errors.** `Error::internal("stored text, line L, column C: …")`, both counted from 1 in characters; a
  constructor's refusal is kept as the cause. Nothing a reader is given makes it panic (memory: the T4 notes below).
- **Deep values (unit T2).** `read_value` and `print_value` run a form whose `MAX_DEPTH` is below the default
  through `stack::with_depth` ([../stack/map.md](../stack/map.md)). `read_value` passes the depth the tokenizer
  measured. `print_value` first prints with a writer cut at 64 open groups (`Writer::is_cut`, which a recursive
  form checks before it writes), then prints again at the form's bound only if the writer was cut. `Text` now
  requires `Send + Sync`, so the work can move to another thread. A text past the bound is refused with "nested
  deeper than the limit of N groups" and its line and column.

**The layout (unit T4).** A group prints on one line, its items one space apart, when it fits before column
100; an atom prints whole wherever it falls. A group that does not fit breaks: its tag and the items before its
first `:label` stay on its first line, and each label with its value, and in a list each item after the first,
starts a new line. Each new line of a broken group is indented two columns per group around its items, the group
itself included (2 for a top-level group's lines), at most 64 columns, whatever came before the group on the line
where it opened.

- Before T4 the indentation came from the line the group opened on, so it grew by two with every labelled sibling
  that broke: a struct type of 1,000 fields printed 931 kB, 100,000 fields 10 GB, whose read aborted. A printed
  line now holds at most 64 columns of indentation more than its tokens, and the lines are at most the items, so
  the printed size is linear in the tree's (`printed_size_is_linear_in_the_number_of_fields`: 113.8, 115.8 and
  117.8 bytes per field at 1,000, 10,000 and 100,000 fields; `every_broken_sibling_indents_by_its_depth`;
  `indentation_stops_at_sixty_four_columns`). The cap holds a chain of labelled groups 4,096 deep to linear size.
- **The writer's bound (F2 fix round 3).** `Writer::reserve(bytes)` lets a form declare bytes it will write; past `MAX_TEXT_BYTES` the writer drops what it holds and ignores every later token, and `finish` refuses with the reader's condition (`INTERNAL_ERROR`, 'a text of N bytes is longer than the limit'). It holds the token log (4 bytes a token), the atoms, one width a group and the text: a value chain of 1,900 levels (25.3 MB of text) stores in 2.5 s at an 86 MB peak (debug build).
- **The reader's bound.** A text longer than `MAX_TEXT_BYTES` is refused at line 1, column 1 before anything is
  copied or scanned. The reader copies the text once, measures its nesting in one pass over its bytes (a text nested
  too deep is refused before a value is read), then reads it token by token with two tokens of look-ahead; a
  malformed token is refused when the reader reaches it, and `finish` refuses one after the value. It holds at most
  twice the text's length plus 256 bytes, and no allocation of its own is larger than the text
  (`the_reader_holds_at_most_twice_its_text`); the values a form builds are the form's. Measured in a debug build on
  a 2 MiB thread: `repark-types`' struct type of 100,000 fields with ids and comments (12.3 MB) prints in 1.04 s and
  reads back in 1.8 s, process peak 210 MiB (before T4: 10 GB printed in 134 s, the read aborted).
- **Only what the writer writes.** A string holds no raw control character; its escapes are `\\ \" \n \t \r` and
  `\u{HEX}`, lowercase with no leading zero, only for a control character other than those three. An integer, a
  float, `nan:BITS` and a span are read only in the spelling `write` gives (the value is printed again and
  compared): no `+`, no leading zero, no `-0`, no float that overflows to infinity, and `nan:` takes 16 lowercase
  hex digits of a NaN. Whitespace between tokens stays free, so a text of any older layout reads. Tests in
  `src/text/tests/`: `every_accepted_primitive_text_prints_back_byte_for_byte` (100,000 accepted texts per form)
  and `spellings_the_writer_never_writes_are_refused`.
