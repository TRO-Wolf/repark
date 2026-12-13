# Contract: repark-parser-spark

The navigation map of this crate is [map.md](map.md).

## The one job

Turn the text of a Spark SQL statement into a plan spec, or refuse it with the error Spark's parser gives. It
replaces the text recognizers and the general-purpose SQL parser the Spark door uses today.

## Where it comes from

The owner ruled on 2026-12-06 that RePark writes its own Spark SQL parser. It is written by hand, rule for rule
from the grammar of Apache Spark 4.1.2 (`SqlBaseLexer.g4` and `SqlBaseParser.g4`, Apache License 2.0), which is
read as the specification. The structure and the names are RePark's own. No file of Spark's is copied into this
repository, and no parser generator is used. Apache Spark is credited here and in the repository's `NOTICE` file
when the first grammar-derived code lands. Sail's parser may be read as a reference; nothing is ported from it.

## What it owns

- **The lexer:** tokens, identifiers and their quoting, string and numeric literals, comments, and the keyword
  table with Spark's reserved and non-reserved sets.
- **The parser,** by entry point: a statement, an expression, a data type, and a table or multi-part identifier.
  These are the entries Spark's own parser interface has. `parse_measured` also returns the deepest nesting the parser reached
  (`Measured`), which the analyzer's stack budget reads (unit B1b-1; card B1B1-C2 of the analyzer's contract).
- **The parser options.** The settings that change what Spark's grammar accepts (ANSI, reserved keywords,
  double-quoted identifiers, escaped string literals, the legacy precedence of set operations), taken from the
  settings snapshot as one explicit value.
- **Parse errors:** Spark's error condition, parameters and position for a statement Spark rejects.

## What must always hold

1. **It agrees with Spark's parser.** On every statement and fragment of the corpus (engine unit P0, extended
   nightly), this parser accepts what Spark 4.1.2 accepts and rejects what Spark rejects, under each option
   setting the corpus records.
2. **It rejects as Spark rejects.** For a rejected statement, the error condition and the position equal
   Spark's.
3. **Its only output is the plan spec.** It reads no catalog, resolves no name, infers no type, and makes no
   rewrite that changes what a statement means. Replacing this parser would touch this crate alone.
4. **Every node has its span.** The span is the text the node was parsed from.
5. **Print and parse agree.** Printing a plan spec this parser produced and parsing the print again gives an
   equal plan.
6. **An interval's fields are fixed at parse.** `INTERVAL '1' DAY` is a day-time interval from day to day from
   this point on.
7. **It never panics and never runs away.** Any input ends in a plan or an error. Nesting depth is bounded and
   past the bound the answer is an error, not a stack overflow.
8. **No state outside its arguments** (rule 7): text and options in, a plan or an error out. The parser reads no
   clock and holds no time zone data. Spark folds some datetime literals while it parses: `DATE 'today'` and
   `TIMESTAMP 'now'` with the wall clock, and any timestamp literal in a region time zone with that zone's
   rules. For these the options carry the statement's start instant and a zone-rules lookup, both handed in by
   the session. Without them such a literal is refused by name; it is never folded from ambient state.

## What it may depend on

`repark-plan-spec`, `repark-types`, `repark-conf` (to build the options from a snapshot) and `repark-error`. No
outside crate today, and none is expected: a hand-written parser needs none.

## What it must not contain

- Recognizers that act on raw text ahead of the parser. A construct is parsed or it is refused.
- Any knowledge of tables, functions that exist, or types of columns.
- A second dialect. ANSI SQL or another dialect is a second parser crate that produces the same plan spec.

## Exit tests

Each parser unit is done when its slice of the corpus agrees with Spark on accept and reject, and print then
parse gives an equal plan.

- **P1** words: the lexer, identifiers, literals, type names, intervals.
- **P2** expressions: precedence, casts, `CASE`, windows, lambdas, named arguments, parameter markers.
- **P2b** (ruled 2026-12-07 on unit P2's halt): with the start instant and the zone rules supplied, the trees
  of the literals Spark folds with them equal Spark's on a measured grid: the special values, a zone written in
  the literal, a region session zone, and the gaps and overlaps of daylight saving. The types crate's reader of
  user-written type texts is gone and its measured cells run against this crate's reader.
- **P3** queries: `SELECT` and its clauses, joins, `LATERAL`, set operations, common table expressions, grouping
  sets, `PIVOT`, sampling, time travel, hints.
- **P4** row changes: every `INSERT` form, `DELETE`, `UPDATE`, `MERGE`.
- **P5** DDL and commands, with the Iceberg extensions RePark supports.
- **P6** parse errors: condition and position equal Spark's on every rejected statement of the corpus.
- **P7** the corpus job in CI, the nightly that asks Spark about statements not seen before, and no panic under
  a fuzzer.

**Stop rule:** if queries are below 95% agreement on the corpus after P3 and one round of fixes, the
hand-written approach goes back to the owner.

## Ideas this follows

ClickHouse's hand-written parser and its "expected one of" errors; Spark's grammar as the specification. Every
Rust engine reviewed keeps its parser in a crate of its own.

## Per-file rules

What a source file does case by case, where a unit has set it down.

| File | Rules |
|---|---|
| `src/parse/call.rs` | Since unit STR1, `paren_rest`: a parenthesised list of two or more items is the builtin `struct` call marked as the row constructor (`CallScope::Internal`); `STRUCT(...)` keeps `CallScope::Builtin`. The IN-subquery and `VALUES` unpacking sites accept both; PIVOT's `FOR (a, b)` keeps its builtin `struct`. The trees fixture prints both as `builtin`. |
