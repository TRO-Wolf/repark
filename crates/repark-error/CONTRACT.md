# Contract: repark-error

The navigation map of this crate is [map.md](map.md).

## The one job

An error is a value that says which of Spark's error conditions it is, with what parameters, and where in the
query it points. Everything else (the text a user reads, the Python exception a door raises) is derived from that
value in one place.

## What it owns

- **The condition table.** One entry per error condition RePark can raise: Spark's condition name (for example
  `UNRESOLVED_COLUMN.WITH_SUGGESTION`), its SQLSTATE, its message template with named parameters, and the Spark
  exception family it belongs to (analysis, parse, arithmetic, and so on). Entries are added as units need them
  and each is measured on Spark 4.1.2; none is imported in bulk from a Spark file.
- **The error value.** A condition, its parameter values, an optional query context, and an optional cause.
- **The source span and the query context.** A span is a start and stop offset in a statement's text with its
  line and column. A query context is the span plus what Spark prints with it: the object it belongs to and the
  fragment. Every plan-spec node carries a span from this crate.
- **The renderer.** The only code that turns an error into text, in Spark's form: the bracketed condition, the
  message, the SQLSTATE, and the context summary.
- **Internal errors.** A defect in RePark (a broken invariant, an impossible state) is one condition of its own,
  kept apart from errors a user can cause.
- **The stored text form's machinery.** The escaping, the writer, the reader and the trait from which every
  engine crate builds the text form of its own values: a plan, a type, a signature. It lives at the bottom of
  the graph so that the plan spec, the logical plan and the function declarations share one format and one
  place where a hostile text is refused, and so that each crate can give the form to its own types.
- **Enough stack for deep work** (unit T2). The engine's one limit on how deep a plan may nest, and a helper that
  runs a closure on a stack sized for a stated depth. Code that recurses over a plan with a large frame (a
  reader, a printer, a validator, an analyzer pass) runs through it. Nothing in the engine sizes a stack or
  bounds a plan's depth any other way, so the parser, the stored form and every later pass agree on what "too
  deep" means.

## What must always hold

1. **Spark's text, exactly.** For a condition in the table, the rendered message equals what Spark 4.1.2 prints
   for the same parameters, byte for byte. Each entry has a measured cell that proves it.
2. **A message cannot be built wrong.** Constructing an error checks that every parameter its template names is
   supplied and that none is supplied that it does not name. The check is in the constructor, not in the renderer.
3. **Errors stay inspectable.** No error is only a formatted string. A caller can read the condition and the
   parameters; tests match on those, and a door maps the family to its exception type.
4. **Errors are plain values.** They can be cloned, compared, sent to another thread and serialized, because a
   worker on another machine has to send one back to the coordinator.
5. **No panic.** This crate has no path that panics on input it is given.
6. **Nothing above it.** It depends on no other workspace crate.

## What it may depend on

No workspace crate. No outside crate today. An outside dependency is asked of the owner by name in the unit that
needs it; none is expected for F1.

## What it must not contain

- A message RePark invents for a condition Spark has. Where RePark refuses something Spark accepts, the
  condition is RePark's own, named as such, and listed in the divergence records.
- Logging, metrics, or any decision about which of two errors wins. The analyzer decides that from the
  dialect's precedence table.
- Positions computed from text here. Front ends compute spans; this crate only carries and prints them.

## Exit tests

- **F1:** a rendered message equals Spark's text for a first set of 30 conditions measured on Spark 4.1.2, the
  name-capture errors of 2026-12-06 among them. A constructor rejects a missing and an unknown parameter.
  Serialization round trip.
- Later units add conditions with their measured cells; a condition without a cell does not merge.

## Ideas this follows

Spark's error conditions with their query context; DuckDB's typed error details.
