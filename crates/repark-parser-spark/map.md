# repark-parser-spark: Spark SQL text to a plan spec

**Ring 2 (front ends) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit P1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Files

| Path | Holds |
|---|---|
| `src/lib.rs` | The modules and the public names. |
| `src/token.rs` | `TokenKind` (closed, 56 kinds, one of them `Keyword`), `Channel`, `Token`. |
| `src/keyword.rs`, `src/keyword/table.rs` | `Keyword` (closed, 397), `Reservation`; the table of spellings and facts. |
| `src/lexer.rs`, `src/lexer/letters.rs` | `tokenize`, `Lexed`; the letter ranges measured on Spark's JVM. |
| `src/options.rs` | `LexOptions`, `StringLiterals`, `ParseOptions` (every setting the grammar reads, the session zone, the statement's start instant, `SuppliedRules`), built from a settings snapshot. |
| `src/value.rs` | `string_value`, `identifier_value`. |
| `src/parse.rs` | The nine entry points (`parse_ddl` is Spark's `DataType.fromDDL`), `DEPTH_LIMIT`, the parser's cursor, spans and deferred errors; `parse_measured` returns the statement and the deepest nesting the parser reached (`Measured`). |
| `src/parse/expression.rs`, `call.rs` | Boolean, predicate and value expressions; primaries, parentheses, lambdas, calls. |
| `src/parse/special.rs`, `postfix.rs`, `window.rs` | `CASE`, `CAST`, `TRIM` and the other special forms; `COLLATE`, `::`, `:`, `[ ]`, `.`; window specs and sort items. |
| `src/parse/literal.rs`, `interval.rs`, `interval/legacy.rs`, `datetime.rs`, `zoned.rs` | Constants, typed and interval literals, Spark's date, time and interval string readers (`legacy.rs`: the pre-3.0 day-time reader); `zoned.rs` folds the datetime literals that read the clock or a zone's rules. |
| `src/parse/datatype.rs`, `name.rs`, `lambda.rs`, `refuse.rs` | Types; identifiers; lambda variables; every refusal, the grammar left outside (`OUTSIDE_GRAMMAR`) and the one door to the types crate's errors. |
| `src/parse/command.rs`, `command/` | DDL and commands, the Iceberg extension's statements (unit P5); notes in [src/parse/command/map.md](src/parse/command/map.md). |
| `src/parse/syntax.rs`, `syntax/` | Parse errors (unit P6): the recovery hints Spark's ANTLR parser gives, the command context; notes, position rules and listed differences in [src/parse/syntax/map.md](src/parse/syntax/map.md). |
| `src/parse/query.rs`, `select.rs`, `relation.rs`, `relation/`, `pipe.rs`, `settle.rs` | Queries: `WITH`, set operations, result clauses, subqueries; the query specification; the `FROM` clause (`function.rs`: table functions, `pivot.rs`: `PIVOT`, `UNPIVOT`); the pipe operators; origins Spark's builder does not set. |
| `src/parse/change.rs`, `change/merge.rs` | Row changes: `WITH` or `FROM` before them, every `INSERT` form, `DELETE`, `UPDATE`; `MERGE` and its clauses. |
| `tests/tokens.rs`, `tests/fixtures/tokens.txt` | 2,401 texts with Spark's token streams and values; the whole-corpus and 200,000-text fuzz checks run ignored, given `REPARK_LEXER_CORPUS`. |
| `tests/trees.rs`, `tests/trees/`, `tests/fixtures/trees.txt`, `queries.txt`, `changes.txt`, `commands.txt` | 11,118 expression rows, 7,198 query rows, 4,419 row-change rows and 2,443 command rows (settings) with Spark's tree in the shape text (`tests/trees/command/`: the command shapes); the whole-corpus and 300,000-text fuzz checks run ignored, given `REPARK_PARSER_CORPUS`. Cells c08188, c09284 and c09305 (array type texts of 300, 400 and 450 levels) are refused with `REPARK_TYPE_NESTING_TOO_DEEP` on purpose (`PAST_THE_TYPE_BOUND`, owner ruling DT1); Spark reads them. |
| `tests/fixtures/errors.txt` | 338 refused texts (252 questions: condition, hint, ANTLR's report, context, statement word; and the position probes; none the spell gate flags) with Spark's whole error, held equal by `the_error_fixture_refuses_with_sparks_whole_error`. |
| `tests/precedence.rs`, `tests/precedence/` | Every operator pair, generated from the precedence table; every set-operator and join pair, generated from the association table. |
| `tests/trees/zones.rs`, `tests/fixtures/zone_rules.txt` | The test zone-rules lookup: Java's `ZoneRules` algorithm over the transitions and recurring rules dumped from Spark's JVM (52 zones, the short-id table, provenance line). |
| `tests/trees/datetimes.rs`, `tests/fixtures/datetimes.txt`, `printing.txt` | 27,827 datetime literal cells (special values, zone ids, every gap and overlap of 16 zones in 8 years) with Spark's tree and clock window; 5,160 timestamps printed under region session zones; purity and refusal tests; `tests/fixtures/time_literals.*` (108 recorder cells: `TIMESTAMP`, `TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`, `TIME` and `DATE` literals with a blank or control byte before a leading `T`, a sign, a date-time `T`, a trailing zone, and `TIME` with an AM/PM suffix before trailing control bytes) and the tests `time_only_literals_and_their_neighbours_read_as_spark_read_them`, `a_blank_before_a_time_only_t_is_refused`, `a_rewind_restores_the_count_of_clock_reads`, `a_session_zone_the_supplied_rules_do_not_know_is_refused_as_unknown`. |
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
that needs a missing input is refused with `REPARK_DATETIME_INPUT_MISSING`, naming the literal and the input; a session zone that the supplied rules do not know is refused with `REPARK_DATETIME_ZONE_UNKNOWN`; one that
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
- Spark tests a leading `T` against the untrimmed text (`j == 0` in `parseTimestampString`), so a blank or control byte before it refuses the literal; `TIME` trims only spaces on the right before it looks for `AM`/`PM` (`UTF8String.trimRight`), so `TIME '01:00 PM\t'` is refused.

**The type-text reader** is this crate's alone since unit P2b: `parse_data_type`, `parse_table_schema` and `parse_ddl`.
The types crate's reader and its options left; its read-back cells (5,721), reader grid (9,288), identifier letters
(3,253), letter table and findings run here (`tests/types/`), all equal to Spark, with the round trip "print a type,
read it back". The grammar fixes that took are in `src/parse/map.md` ("Type texts read alone").

**Parse errors (P6).** A refusal equals Spark's in condition, parameters, rendered message and query context on 2,968
of the corpus's 3,012 refused pairs; the hint rules, the position rules and the listed differences are in
[src/parse/syntax/map.md](src/parse/syntax/map.md).

**Not done.** The contract credits Apache Spark in the repository's `NOTICE` file when grammar-derived code
lands; units P2 and P3 stayed inside their crates, so the `NOTICE` entry is still owed.
