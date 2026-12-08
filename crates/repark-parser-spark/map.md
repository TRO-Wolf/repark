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
| `src/options.rs` | `LexOptions`, `StringLiterals`, `ParseOptions` (every setting the grammar reads, the session zone, the statement's start instant, `SuppliedRules`), built from a settings snapshot. |
| `src/value.rs` | `string_value`, `identifier_value`. |
| `src/parse.rs` | The nine entry points (`parse_ddl` is Spark's `DataType.fromDDL`), `DEPTH_LIMIT`, the parser's cursor, spans and deferred errors. |
| `src/parse/expression.rs`, `call.rs` | Boolean, predicate and value expressions; primaries, parentheses, lambdas, calls. |
| `src/parse/special.rs`, `postfix.rs`, `window.rs` | `CASE`, `CAST`, `TRIM` and the other special forms; `COLLATE`, `::`, `:`, `[ ]`, `.`; window specs and sort items. |
| `src/parse/literal.rs`, `interval.rs`, `interval/legacy.rs`, `datetime.rs`, `zoned.rs` | Constants, typed and interval literals, Spark's date, time and interval string readers (`legacy.rs`: the pre-3.0 day-time reader); `zoned.rs` folds the datetime literals that read the clock or a zone's rules. |
| `src/parse/datatype.rs`, `name.rs`, `lambda.rs`, `refuse.rs` | Types; identifiers; lambda variables; every refusal, the grammar left outside (`OUTSIDE_GRAMMAR`) and the one door to the types crate's errors. |
| `src/parse/command.rs`, `command/` | DDL and commands, the Iceberg extension's statements (unit P5); notes in [src/parse/command/map.md](src/parse/command/map.md). |
| `src/parse/syntax.rs`, `syntax/` | Parse errors (unit P6): the recovery hints Spark's ANTLR parser gives, the command context; notes, position rules and listed differences in [src/parse/syntax/map.md](src/parse/syntax/map.md). |
| `src/parse/query.rs`, `select.rs`, `relation.rs`, `relation/`, `pipe.rs`, `settle.rs` | Queries: `WITH`, set operations, result clauses, subqueries; the query specification; the `FROM` clause (`function.rs`: table functions, `pivot.rs`: `PIVOT`, `UNPIVOT`); the pipe operators; origins Spark's builder does not set. |
| `src/parse/change.rs`, `change/merge.rs` | Row changes: `WITH` or `FROM` before them, every `INSERT` form, `DELETE`, `UPDATE`; `MERGE` and its clauses. |
| `tests/tokens.rs`, `tests/fixtures/tokens.txt` | 2,401 texts with Spark's token streams and values; the whole-corpus and 200,000-text fuzz checks run ignored, given `REPARK_LEXER_CORPUS`. |
| `tests/trees.rs`, `tests/trees/`, `tests/fixtures/trees.txt`, `queries.txt`, `changes.txt`, `commands.txt` | 11,118 expression rows, 7,198 query rows, 4,419 row-change rows and 2,443 command rows (settings) with Spark's tree in the shape text (`tests/trees/command/`: the command shapes); the whole-corpus and 300,000-text fuzz checks run ignored, given `REPARK_PARSER_CORPUS`. |
| `tests/fixtures/errors.txt` | 338 refused texts (252 questions: condition, hint, ANTLR's report, context, statement word; and the position probes; none the spell gate flags) with Spark's whole error, held equal by `the_error_fixture_refuses_with_sparks_whole_error`. |
| `tests/precedence.rs`, `tests/precedence/` | Every operator pair, generated from the precedence table; every set-operator and join pair, generated from the association table. |
| `tests/trees/zones.rs`, `tests/fixtures/zone_rules.txt` | The test zone-rules lookup: Java's `ZoneRules` algorithm over the transitions and recurring rules dumped from Spark's JVM (52 zones, the short-id table, provenance line). |
| `tests/trees/datetimes.rs`, `tests/fixtures/datetimes.txt`, `printing.txt` | 27,827 datetime literal cells (special values, zone ids, every gap and overlap of 16 zones in 8 years) with Spark's tree and clock window; 5,160 timestamps printed under region session zones; purity and refusal tests. |
| `tests/types.rs`, `tests/types/`, `tests/fixtures/readback.tsv`, `reader_grid.tsv`, `identifier_letters.tsv`, `letters.tsv` | The type-text cells and regression tests moved from `repark-types` in unit P2b, run against this crate's readers. |

## Notes for the next unit

Not contract text. Measured on Spark 4.1.2 on 2026-12-07; the fixture cells hold the provenance.

**The lexer (P1, first part)** is token for token with Spark on 150,036 texts. The parser may rely on:
`tokenize` never fails and ends in one `End`; `visible()` is the default channel; a span is Spark's
(inclusive, in code points, `line` from 1, `column` from 0); `>>` is two `Greater` tokens while an `ARRAY`,
`MAP` or `STRUCT` is open; a literal's value is per token and adjacent literals are joined by the parser; an
unclosed comment is the parser's to raise. Upper-casing is Java's per code point (`ſelect` is `SELECT`);
`!>` is `<=`, `!<` is `>=`; an unterminated quote is `Unrecognized`, never an error.

**The grammar's notes** (the layout of the expression and query grammars, the depth limit and its table, the
plan limit, the settings that reach the grammar, the type grammar, the commands, and what surprised in
Spark's builders) are in [src/parse/map.md](src/parse/map.md).

**Datetime literals with a clock and zone rules (unit P2b).** Measured on Spark 4.1.2, Zulu 17.0.15, tzdb 2025a.
The options carry `session_zone` (a `repark_types::ZoneName`, read from `spark.sql.session.timeZone` by Spark's
`getZoneId`), `statement_start` (microseconds since 1970-01-01T00:00Z, the session's one clock read) and
`zone_rules` (`SuppliedRules`, an `Arc<dyn ZoneRules>` compared and hashed by pointer). Absence is a value: a literal
that needs a missing input is refused with `REPARK_DATETIME_INPUT_MISSING`, naming the literal and the input; one that
is invalid anyway stays `INVALID_TYPED_LITERAL`. A fixed-offset session zone needs no rules.

- What reads what: `'now'`, `'today'`, `'tomorrow'`, `'yesterday'` (any case, Java-trimmed, a zone suffix checked and
  then ignored, never after `now`) read the clock and the session zone; a time-only `TIMESTAMP` reads the clock and
  its own or the session zone; a region zone in a literal, or a region session zone under an LTZ timestamp, reads the
  rules; `TIMESTAMP_NTZ` with a region suffix asks the rules only whether the region exists. `epoch`, `DATE` without a
  special word and `TIME` read nothing.
- Spark reads its clock once per literal (400 statements of 20 `'now'`s: all 20 values distinct and increasing). The
  parser has one instant per statement and gives the n-th clock-reading literal, in parse order, `instant + n`
  microseconds; checkpoints and rewinds restore the count.
- Gaps move forward by their length; overlaps take the earlier offset; `today` prefers the offset in force at the
  instant (Java's `ZonedDateTime.with`). Under `timestampType=TIMESTAMP_NTZ`, a `TIMESTAMP` literal with a zone Spark
  cannot read is `INVALID_TIMEZONE` (no context); everywhere else a bad zone is `INVALID_TYPED_LITERAL`.
- What a session's rules must guarantee: the JVM's tzdb version and region ids, case-sensitive and with aliases;
  `offset_at` equal to Java's `getOffset(Instant)` and `local_offsets` equal to its valid offsets and transition, for
  every second from local mean time to the recurring rules. The interface and its reasons are in the types crate's
  notes.
- The corpus comparison gives the parser the start of the clock window the oracle recorded around each parse and
  accepts a timestamp value within that window's width; nothing else is masked.
- Sail (read, nothing ported): `crates/sail-sql-analyzer/src/literal/datetime.rs` keeps a timestamp literal's zone as
  text (`TimestampValue.timezone`) and resolves it after parsing; its parser folds no special value.

**The type-text reader** is this crate's alone since unit P2b: `parse_data_type`, `parse_table_schema` and `parse_ddl`.
The types crate's reader and its options left; its read-back cells (5,721), reader grid (9,288), identifier letters
(3,253), letter table and findings run here (`tests/types/`), all equal to Spark, with the round trip "print a type,
read it back". The grammar fixes that took are in `src/parse/map.md` ("Type texts read alone").

**Parse errors (P6).** A refusal equals Spark's in condition, parameters, rendered message and query context on 2,968
of the corpus's 3,012 refused pairs; the hint rules, the position rules and the listed differences are in
[src/parse/syntax/map.md](src/parse/syntax/map.md).

**Not done.** The contract credits Apache Spark in the repository's `NOTICE` file when grammar-derived code
lands; units P2 and P3 stayed inside their crates, so the `NOTICE` entry is still owed.
