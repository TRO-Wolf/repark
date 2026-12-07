# repark-parser-spark: Spark SQL text to a plan spec

**Ring 2 (front ends) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit P1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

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
  These are the entries Spark's own parser interface has.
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

## Files

| Path | Holds |
|---|---|
| `src/lib.rs` | The modules and the public names. |
| `src/token.rs` | `TokenKind` (closed, 56 kinds, one of them `Keyword`), `Channel`, `Token`. |
| `src/keyword.rs`, `src/keyword/table.rs` | `Keyword` (closed, 397), `Reservation`; the table of spellings and facts. |
| `src/lexer.rs`, `src/lexer/letters.rs` | `tokenize`, `Lexed`; the letter ranges measured on Spark's JVM. |
| `src/options.rs` | `LexOptions`, `StringLiterals`, `ParseOptions` (every setting the grammar reads), built from a settings snapshot. |
| `src/value.rs` | `string_value`, `identifier_value`. |
| `src/parse.rs` | The eight entry points, `DEPTH_LIMIT`, the parser's cursor, spans and deferred errors. |
| `src/parse/expression.rs`, `call.rs` | Boolean, predicate and value expressions; primaries, parentheses, lambdas, calls. |
| `src/parse/special.rs`, `postfix.rs`, `window.rs` | `CASE`, `CAST`, `TRIM` and the other special forms; `COLLATE`, `::`, `:`, `[ ]`, `.`; window specs and sort items. |
| `src/parse/literal.rs`, `interval.rs`, `interval/legacy.rs`, `datetime.rs` | Constants, typed and interval literals, Spark's date, time and interval string readers (`legacy.rs`: the pre-3.0 day-time reader). |
| `src/parse/datatype.rs`, `name.rs`, `lambda.rs`, `refuse.rs` | Types; identifiers; lambda variables; every refusal, the statement hook and the one door to the types crate's errors. |
| `src/parse/query.rs`, `select.rs`, `relation.rs`, `relation/`, `pipe.rs`, `settle.rs` | Queries: `WITH`, set operations, result clauses, subqueries; the query specification; the `FROM` clause (`function.rs`: table functions, `pivot.rs`: `PIVOT`, `UNPIVOT`); the pipe operators; origins Spark's builder does not set. |
| `src/parse/change.rs`, `change/merge.rs` | Row changes: `WITH` or `FROM` before them, every `INSERT` form, `DELETE`, `UPDATE`; `MERGE` and its clauses. |
| `tests/tokens.rs`, `tests/fixtures/tokens.txt` | 2,401 texts with Spark's token streams and values; the whole-corpus and 200,000-text fuzz checks run ignored, given `REPARK_LEXER_CORPUS`. |
| `tests/trees.rs`, `tests/trees/`, `tests/fixtures/trees.txt`, `queries.txt`, `changes.txt` | 11,118 expression rows, 7,198 query rows and 4,419 row-change rows (settings) with Spark's tree in the shape text; the whole-corpus and 300,000-text fuzz checks run ignored, given `REPARK_PARSER_CORPUS`. |
| `tests/precedence.rs`, `tests/precedence/` | Every operator pair, generated from the precedence table; every set-operator and join pair, generated from the association table. |

## Notes for the next unit

Not contract text. Measured on Spark 4.1.2 on 2026-12-07; the fixture cells hold the provenance.

**The lexer (P1, first part)** is token for token with Spark on 150,036 texts. The parser may rely on:
`tokenize` never fails and ends in one `End`; `visible()` is the default channel; a span is Spark's
(inclusive, in code points, `line` from 1, `column` from 0); `>>` is two `Greater` tokens while an `ARRAY`,
`MAP` or `STRUCT` is open; a literal's value is per token and adjacent literals are joined by the parser; an
unclosed comment is the parser's to raise. Upper-casing is Java's per code point (`ſelect` is `SELECT`);
`!>` is `<=`, `!<` is `>=`; an unterminated quote is `Unrecognized`, never an error.

**The grammar's notes** (the layout of the expression and query grammars, the depth limit and its table, the
plan limit, the settings that reach the grammar, the type grammar, the statement hook, and what surprised in
Spark's builders) are in [src/parse/map.md](src/parse/map.md).

**Not done.** The contract credits Apache Spark in the repository's `NOTICE` file when grammar-derived code
lands; units P2 and P3 stayed inside their crates, so the `NOTICE` entry is still owed.
