# repark-error: every error RePark can raise, as data

**Ring 0 (foundation) of RePark's own engine.** Status: first code, engine unit F1, on F0's skeleton.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Files

| Path | Holds |
|---|---|
| `src/lib.rs` | The modules and the public names. |
| `src/condition.rs`, `src/condition/*.rs` | The condition table: one constant per condition, `Condition` (closed, 252 entries) and `Family`; `parsing.rs` holds the 65 of the query and row-change grammars, `command.rs` the 39 of the command grammar (unit P5), `function.rs` 27, `relation.rs` the 13 of unit ERR1, `grouping.rs` the 14 of units ERR2 and GRP1, `catalog.rs` 3, `analysis.rs` 4, `typing.rs` the 7 type-rule conditions of unit A2, `join.rs` the 3 join conditions of unit ERR3, `window.rs` the 17 window conditions of unit ERR3 and `subquery.rs` the 5 of unit ERR4. |
| `src/template.rs` | Placeholders `<name>` (letters, digits, `_`, `-`) and rendering. |
| `src/context.rs` | `Span`, `SqlObject`, `Fragment`, `Position`, `QueryContext` (a fragment, a position, or a command alone); Spark's context summary and the parser's `== SQL ==` block. |
| `src/error.rs` | `Error`, `ParameterError`; the message and the printed text. |
| `src/codec.rs` | The error's text form and its reader. |
| `tests/cells.rs`, `tests/fixtures/cells.txt` | The 254 measured cells of the 239 Spark conditions. |
| `src/text.rs` | The stored text form: `Text`, `print_value` (fallible), `read_value`, `MAX_DEPTH`; and the tab escaping of the line forms (`escape`, `unescape`), which `repark-conf` uses. |
| `src/text/doc.rs`, `src/text/read.rs`, `src/text/forms.rs` | `Writer` and the printer; `Token`, the tokenizer and `Reader`; the primitives' forms and `Span`'s. Tests in `src/text/tests.rs` and `src/text/tests/`. |
| `src/stack.rs` | `PLAN_NESTING_LIMIT` and `with_depth`, the stack for deep work (unit T2); notes in [src/stack/map.md](src/stack/map.md), tests in `src/stack/tests.rs`. |

## Notes for the next unit

Not contract text. Measured on Spark 4.1.2 on 2026-12-07; the cells hold the provenance.

**How Spark builds the text.**

1. A parameter is `<name>`. A template is its message lines joined by a newline; a sub-condition's lines,
   joined the same way, follow the parent's after one space (an empty parent or sub-template still adds the
   space). A value is written once and never read as a template. The SQLSTATE is the parent's.
2. The message is `[CONDITION] text SQLSTATE: state`.
3. Printed by family: a parse error is a newline, the message, then either a newline and the context summary or
   ` (line L, pos P)` and the `== SQL ==` block with `-` times P and `^^^` under line L; an analysis error adds
   `; line L pos P` (Spark then appends the plan, which this crate does not render); every other family adds a
   newline and the summary when there is a context.
4. The summary is `== SQL[ of TYPE NAME] (line L, position C+1) ==`, then each line of the text around the
   fragment, at most 32 characters each side with `...` where cut, and a line of spaces and `^` under it.
5. PySpark's exception class follows the family; an internal error is not converted and reaches Python as
   `py4j.protocol.Py4JJavaError`.

**Choices F1 made.**

- Offsets count characters (Unicode scalar values), as Spark's parser counts code points. Spark's summary
  indexes UTF-16 units, so text with characters outside the Basic Multilingual Plane can differ; not measured.
- A `Fragment` carries the whole statement text (`Arc<str>`): the summary prints text around the fragment.
- `Position` is a parse error with no query context (Spark's `start` and command): it prints the `== SQL ==`
  block and has no summary.
- `CAST_INVALID_INPUT` carries `ansiConfig`, which its template does not print (Spark's own allow-list). The
  table names it as the entry's unprinted parameter, so the constructor requires it and refuses any other.
- A RePark defect is `INTERNAL_ERROR`: a refused parameter (`From<ParameterError>`) and malformed error text
  both become one. A loaded chain holds at most 64 errors. A position past its text prints at most one `-` per
  character of the text, so no input makes the renderer panic.
- Not reproduced, no cell measured: Spark's `$` escape before a placeholder.
- A `_LEGACY_ERROR_` condition prints no bracketed prefix, and a condition with no SQLSTATE prints none
  (`sql_state` is an `Option`; cell `decimal_scale_exceeds_precision`).
- `Family::Spark` is a plain `SparkException`, which PySpark leaves as `py4j.protocol.Py4JJavaError`
  (`UNSUPPORTED_TIME_PRECISION`, `COLLATION_INVALID_NAME`).

- A `_LEGACY_ERROR_TEMP_*` message is the rendered text alone, with no `[NAME]` prefix and no SQLSTATE, as
  Spark prints it (unit P2, cells `interval_*`, `like_any_empty`, `decimal_scale`).
- A parse error with a command and no position (`QueryContext::Command`, unit P1) prints a newline, the
  message, a newline, `== SQL ==`, a newline and the text, with no caret: Spark's `UNCLOSED_BRACKETED_COMMENT`,
  whose origin holds no line and position (cell `unclosed_bracketed_comment`).

**The error's text form.** Line one is `repark-error 1`; then, for the error and each cause in turn,
`condition<TAB>NAME`, one `parameter<TAB>name<TAB>value` per parameter, and for a context either
`fragment<TAB>start<TAB>stop<TAB>line<TAB>column`, an optional `object<TAB>type<TAB>name` and `text<TAB>…`,
or `position<TAB>line<TAB>column` and `text<TAB>…`, or `text<TAB>…` alone for a command. Every field is escaped by `text::escape`: `\`, `	`,
`
` and `
`, nothing else.

**The cell form (unit F6 takes it over for the recorder).** UTF-8 text, one field per line, fields
separated by a tab and escaped as above. A cell starts with `cell<TAB>id` and ends with `end`. Provenance:
`spark` (version), `recorded` (UTC, `…Z`), `settings` (one `key=value` field per setting), `door` (`sql` or
`conf.get`), `setup` (repeated) and `statement`. The answer: `python`, `java`, `condition`, `sqlstate`,
`template`, `parameter<TAB>name<TAB>value` (repeated), the context as in the error's text form but under the
key `context` (`context<TAB>fragment<TAB>…`, `context<TAB>position<TAB>…` or `context<TAB>command`) with `object` and `text`,
then `fragment`, `summary`, `message` (PySpark's `getMessage()`), `printed` (`str()` of the exception, the
plan cut off) and `plan` (`yes` when Spark appended one). The reader in `tests/cells.rs` uses only the
standard library and `text::unescape`.

**Public items and who needs them.** `Condition`, `Family`, `Error`, `ParameterError`, `QueryContext`,
`Fragment`, `Position`, `Span`, `SqlObject`: this contract, every later engine crate. `text::escape` and
`text::unescape`: `repark-conf`'s snapshot form and F6's recorder. `Fragment::fragment` and
`Fragment::summary`: a door's query context (PySpark's `fragment()` and `summary()`). The text form's header
and depth limit stay inside the crate; `to_text` and `from_text` are its whole interface.

**Which unit added which condition,** and how one is added (one line in one list), are in
[src/condition/map.md](src/condition/map.md).

**The stored text form** (unit T1) and **enough stack for deep work** (unit T2): the public items, the example of
how a crate gives one of its own types a stored form, the bounds and how a deep pass gets its stack are in
[src/text/map.md](src/text/map.md).
