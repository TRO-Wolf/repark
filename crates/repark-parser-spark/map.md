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
8. **No state outside its arguments** (rule 7): text and options in, a plan or an error out.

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
| `src/options.rs` | `LexOptions`, `StringLiterals`, built from a settings snapshot. |
| `src/value.rs` | `string_value`, `identifier_value`. |
| `tests/tokens.rs`, `tests/fixtures/tokens.txt` | 2,401 texts with Spark's token streams and values; the whole-corpus and 200,000-text fuzz checks run ignored, given `REPARK_LEXER_CORPUS`. |

## Notes for the next unit

Not contract text. Measured on Spark 4.1.2 on 2026-12-07; the fixture cells hold the provenance.

**The lexer is done (P1, first part).** On the whole P0 corpus (149,757 texts) and 279 written texts, the
token stream equals Spark's in kind, channel, span and text, the unclosed-comment flag equals Spark's, and
every string and quoted-identifier value equals Spark's under the three string settings: 8,576,636 tokens,
1,132,905 values, no difference. The fixture keeps texts from the facade and scoreboard sources and written
ones only; the texts from Spark's own test files stay outside the repository.

**Token kinds.** One kind per Spark token type, with RePark's names (`tests/tokens.rs::spark_name` maps
each to Spark's). Keywords are `TokenKind::Keyword(Keyword)`, named by their spelling: Spark's
`BINARY_HEX`, `IDENTIFIER_KW`, `PERCENTLIT` and `SETMINUS` are `X`, `Identifier`, `Percent` and `Minus`;
`REGEXP` is `Rlike` and `TEMP` is `Temporary`, as in Spark. `End` is Spark's `EOF`.

**What the parser may rely on.**

- `tokenize` never fails. It returns every token, hidden ones included, and one `End` token. `visible()`
  is the default channel: hints (`HintStart`, `HintEnd`) are on it; comments and whitespace are hidden.
- A span is Spark's: `start` and `stop` inclusive, counted in code points, `line` from 1 (only `\n` starts
  a line), `column` from 0 in code points. Spark's lexer reads a `CodePointCharStream`, so its offsets count
  code points, not UTF-16 units: in `SELECT '😀😀' AS x, 1 AS y` the literal is 7 to 10 and `y` is 23. The
  `End` token's span has `stop == start`; Spark prints `start - 1`, which a `usize` cannot hold for an
  empty text, and the text `<EOF>`. `byte_start` and `byte_end` slice the source.
- An unclosed bracketed comment runs to the end of the text. `unclosed_comment()` is Spark's
  `UNCLOSED_BRACKETED_COMMENT` with the whole text as the command; `unclosed_comment_span()` is the comment.
  Spark raises it only when the parse reaches the end of a statement rule (never for `SET key=value`), so a
  syntax error found first wins: the parser decides when to raise it.
- `>>` and `>>>` are shift tokens only while no `ARRAY`, `MAP` or `STRUCT` keyword is open; each of those
  opens one level and each `>` closes one. The function names count too: in `array(1), 8 >> 1` the shift is
  two `Greater` tokens, as in Spark.
- The value of a literal is per token; adjacent literals are concatenated by the parser, as Spark's
  `createString` does. A double-quoted token is an identifier only when `double_quoted_identifiers` is set.

**The options.** No setting changes the token stream. Spark's lexer has two members,
`has_unclosed_bracketed_comment` and `complex_type_level_counter`, and reads no `SqlApiConf`; the parser
gets the settings. `LexOptions` holds the settings the word functions read: `reserved_keywords`
(`spark.sql.ansi.enabled` and `spark.sql.ansi.enforceReservedKeywords`, measured on every keyword: 77 refuse
`SELECT 1 AS <keyword>` under it and none without it), `double_quoted_identifiers`, and `string_literals`:
`AsWritten` (`spark.sql.parser.escapedStringLiterals`, which wins) or `LegacyConsecutive`
(`spark.sql.legacy.consecutiveStringLiterals.enabled`, which drops doubled quotes) or `Unescaped`.

**What surprised.**

- Upper-casing is Java's `Character.toUpperCase` per code point: `ı` (U+0131) and `ſ` (U+017F) fold to
  `I` and `S`, so `ſelect` is `SELECT` and `1.5ı` is no decimal; U+0345 upper-cases to a Greek capital, so
  it is a letter. The letter table is the measured set, not a Unicode version's.
- `!>` is `LessEqual` and `!<` is `GreaterEqual`; `==` is `Equal`; `*/` alone is `HintEnd`.
- A quoted literal takes the longest closed prefix: `'ab''cd` is `'ab'`, an unrecognized quote and `cd`.
  An unterminated quote is `Unrecognized`, never an error. So are `$`, `@`, `#`, a combining mark,
  U+2029 and U+200B; U+00A0 and U+2028 are whitespace.
- Number rules check the next character after a dot form: `1.5x` is `1`, `.`, `5x`; `1.5é` is a decimal.
- `file://a/b` is one identifier (a letters-only scheme); `s3://b` is not.
- A raw string under `escapedStringLiterals` keeps its quote: Spark cuts one character from each end, so
  `r'a\nb'` is `'a\nb`. A `\U` escape past U+10FFFF and a lone surrogate become `?`, as Java encodes them.
- Spark builds the unclosed-comment error with the start index in the origin's `line` field and no position.
- A nested comment opener followed by `+` does not nest: `/* /*+ x */` is closed.

**Not done.** The contract credits Apache Spark in the repository's `NOTICE` file when grammar-derived code
lands; the repository has no `NOTICE` file, and this unit's scope stayed inside the crate.
