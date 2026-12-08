# map — repark-parser-spark/src/parse/syntax

The notes of unit P6: how a refused statement's error is made equal to Spark's in full (condition, parameters,
rendered message, query context). The crate's contract is [../../../CONTRACT.md](../../../CONTRACT.md); the grammar's notes
are in [../map.md](../map.md). Measured on Spark 4.1.2 (ANTLR runtime 4.13.1) on 2026-12-08.

| File | Holds |
|---|---|
| `../syntax.rs` | `Expected`, `Attempt`, the hint rules (`recovered`, `extra_input`, `hinted`), ANTLR's display of a token kind, the command context for an error with no position. |
| `tests.rs` | One test per rule below and per position rule, every expected value measured on Spark. |

## How Spark makes a parse error

Spark parses twice: first SLL with a bail strategy, then, on any error, LL with `SparkParserErrorStrategy`. Its
error listener throws on the first error the LL pass reports, so the token named and the hint come from ANTLR's
default strategy at the first point the parse cannot go on:

| Where ANTLR stops | Error and hint |
|---|---|
| `match(T)` once the alternative is fixed | `extra input 'X'` when the token after X is T; else `missing 'T'` when X can follow T; else none |
| sync before a block or a loop's first pass, the rest of the rule not empty | `extra input 'X'` when the token after X can start the block; else none |
| sync at a loop's back edge (after one pass) | always `extra input`, also `extra input end of input` |
| a prediction that fails (no viable alternative) | no hint; the first token at which every alternative failed |
| a prediction whose only survivor is predicated off | no hint; the decision's first token (a double-quoted string as a name with double-quoted identifiers off) |

A token is shown in quotes as written, the end as `end of input`. A missing token is its literal name (`'FROM'`,
`')'`) or, for a token with two spellings, its symbolic name (`TEMPORARY`, `RLIKE`; `EQ` for `=` and `==`, measured;
`LTE` and `GTE` by the same rule, never required). A builder error carries its own parameters and the query context
of the enclosing `withOrigin` rule, which is often wider than the fault. A parse error with neither a position nor a
context (a builder error Spark raises outside a rule, an unclosed comment) prints `== SQL ==` and the text after its
message (`QueryContext::Command`, `syntax::with_command`).

## The rules built here

- `Parser::require`, `require_keyword`: a token the grammar requires once the alternative is fixed; on a miss the
  top level (`syntax::recovered`) gives `extra input` when the next token is the required one, else re-parses with the
  token inserted and gives `missing` when the parse then gets past the current token. Plain `expect` gives no hint:
  where Spark is still predicting (`ANALYZE TABLE` against `ANALYZE TABLES`, `CAST` and `EXTRACT`, which fall back to
  a column with an alias list) a hint would be wrong. The sites: `IMMEDIATE`, `FROM` of `DELETE`, `SET` of `UPDATE`,
  `USING` and `THEN` of `MERGE`, `TABLE` of `TRUNCATE` and `REPLACE`, `IS` of `COMMENT ON`, `COMPUTE STATISTICS`,
  `RETURN`, `EXISTS` after `IF NOT`, `FUNCTIONS`, `AND` of `BETWEEN`, `THEN` of `CASE`, `FROM` of `IS DISTINCT`,
  `TRIM` and `OVERLAY`, `=` of an assignment, `JOIN`, the `)` of a subquery, a sample and a column list (its loop
  is a rule of its own), `]`, the `>` of a type. The parse got past the current token when it consumed a token
  after it (`reached`), whatever error it then met.
- `BETWEEN` inside a query is the predicate when the token after it is a literal or a name that is not a keyword:
  no alias is ever followed by one, so Spark's prediction drops the reading of `BETWEEN` as an alias there
  (`SELECT a between b FROM t` is `'FROM': missing 'AND'`). Before a keyword or a mark it stays the predicate only
  when an `AND` follows (the earlier units' rule), as a keyword can go on after an alias (`PIVOT (.. between FOR`).
- The deepest statement Spark parses depends on its JVM's stack and JIT state: a 220 KB statement overflowed in a
  cold JVM (`FAILED_TO_PARSE_TOO_COMPLEX`) and parsed to `DATATYPE_MISSING_SIZE` in a warmed one; the warmed answer
  is the one compared. `FAILED_TO_PARSE_TOO_COMPLEX` points at the entry rule: its first token to the text's end.
- `Parser::close_list`: the closing token of `item (',' item)*` in the same rule: after a comma always `extra
  input` (back edge), else only when the next token is `,`, the closer or a follower the rule names. Call arguments,
  `CALL`, row constructors, partition specs, window lists (followers: a frame, after `PARTITION BY` also `ORDER`).
- `Parser::block_sync`: an optional block before a required word (`MERGE`'s `AND cond` before `THEN`): `extra
  input` when the next token starts the block or is the word, else none.
- `Parser::leftover`: a token left after a complete statement (`SEMICOLON* EOF`): after a `;` always `extra input`,
  else when the next token is `;` or the end, unless an alias could only be that keyword through the predicate the
  setting turns off (`strictIdentifier` reads `ansiNonReserved` under enforced keywords, `nonReserved` otherwise): a
  strict non-reserved word that ANSI leaves non-reserved (`ANTI`, `SEMI`, `MINUS`), or under enforced keywords an
  ANSI-reserved word that is otherwise non-reserved; then Spark's alias decision fails at it, no hint (`ON` is on
  neither path: `extra input`). Used by the statement entry and the commands that check the end.
- Statement-level prediction: after `ALTER TABLE name` and an action word (`ADD`, `DROP`, `SET`, `UNSET`, `RENAME`,
  `REPLACE`, `RECOVER`, `CLUSTER`; after a partition spec only `SET`, `RENAME`, `REPLACE`), after `DROP TEMPORARY`
  and `CREATE [OR REPLACE] [GLOBAL] TEMPORARY`, the token named is the one after the word; `SHOW <word>` is `SHOW
  <kind> FUNCTIONS` (`missing 'FUNCTIONS'`); `IF NOT` commits to `EXISTS`; `UNSET TBLPROPERTIES` recovers `IF
  EXISTS` as ANTLR does.
- A dotted name whose statement alternative is fixed (`DROP TABLE`, `DROP VIEW`, `DELETE FROM`, `UPDATE`, `MERGE
  INTO`, `TRUNCATE TABLE`, `INSERT OVERWRITE`; `Parser::fixed_name`) ends at a `.` that cannot go on, and the `.` is
  named; where Spark predicts through the name (a `FROM` relation, `ALTER TABLE`, `INSERT INTO`) the token after it.
- A double-quoted string where only a name fits (after a `.`, before a call's `(`) is named itself. `INTERVAL` and a
  bare number with no unit is named at the token after the number (a column cannot be followed by a number).
- A join word (`INNER`, `CROSS`, `LEFT`, `RIGHT`, `FULL`, `NATURAL`) after a relation starts the join.
- Builder contexts: the whole statement (`Parser::statement_span`, `whole`: first token to the last before the
  trailing `;`s) for duplicate CTEs, a CTE's `MAX RECURSION`, the pipe operators' refusals, a SQL function's
  parameters, `DECLARE`, `SET TIME ZONE`, `SHOW FUNCTIONS` patterns (quoted as an identifier); the enclosing clause
  for an interval literal (from `INTERVAL`), `CUBE`/`ROLLUP` (the `GROUP BY`), time travel (from `TIMESTAMP`), a
  bucket spec (to `BUCKETS`), a frame bound (with its direction word), a pipe `SET` (the assignment), `EXECUTE
  IMMEDIATE`'s duplicate aliases (the `USING` clause), an alias of too many parts (the named expression, or the
  aliased relation through its column list); none, so the command, for `DESCRIBE .. AS JSON` and a temporary view
  name of three parts. `PARTITIONED BY` mixing columns and transforms lists both (`refuse::described`, Spark's
  `Transform.describe`); `SET TIME ZONE` keeps a day count when the literal names days; a bad `REFRESH` path is
  `_LEGACY_ERROR_TEMP_0064`; an unknown `SHOW .. FUNCTIONS` kind is deferred, as Spark's builder raises it after the
  parse.
- The type-text entries (`parse_data_type`, `parse_table_schema`) report a position and no query context: Spark's
  `parseDataType` sets no SQL text on its origin (`syntax::positioned`).

## Position rules (step 0 item 3)

- A query context's start and stop and a syntax error's column count code points, as ANTLR's code-point stream
  does. Spark's fragment and summary then index the Java string, in UTF-16 units, with those code-point offsets:
  after a character outside the Basic Multilingual Plane, Spark's fragment is shifted (listed below).
- Lines end at `\n` only; `\r` alone is one column of the same line, `\r\n` ends the line at its `\n`; a tab is one
  column. Comments before or inside the fault count as text. Nothing is trimmed: positions are in the text as sent.
- The `== SQL ==` block splits the text at `\n` (Java's `split`, trailing empty lines dropped) and puts `column`
  dashes and `^^^` under the error's line.
- An empty or whitespace-only text is `PARSE_EMPTY_STATEMENT` at the end position; a comment alone is
  `PARSE_SYNTAX_ERROR` at `end of input`; `;` alone is a syntax error at `;`; a trailing `;` is accepted; a second
  statement is `extra input` at its first token.

## Left as listed differences

- **Prediction fallback.** When every alternative of an ANTLR decision fails and one had already ended its rule (SLL
  follows the grammar-wide follow set), ANTLR takes it and the error surfaces later, often at the word that began the
  failed construct (`DELETE FROM t WHERE a IN (SELECT a FROM` names `IN`; `SELECT * FROM t LIMIT 1 OFFSET -` names
  `OFFSET`; `CAST(a INT)` reads `CAST` as a column with the alias list `(a INT)`). Reproducing it needs the generated
  parser's prediction; it is not simulated.
- **A reserved word after a missing token, under enforced keywords.** Spark hints `missing` before some words the
  setting reserves (`REPLACE INTO t ..` is `'INTO': missing 'TABLE'`; `FROM` after a missing `AND`, `END` after a
  missing `THEN`) and not before others (`all` after a missing `)` or `AND`); the hint here is the setting's own.
  Reading reserved words as names in the re-parse was measured and dropped: it fixed three pairs and broke six.
- **UTF-16 fragments.** Spark's fragment and summary after a character outside the Basic Multilingual Plane; the
  renderer is `repark-error`'s and indexes code points.
- **A decimal literal past 38 digits** (`1.20E-38BD`): Spark rethrows the arithmetic error as a parse error, so its
  message starts with a line break; the condition's family here is the type's. Carrying the family on the error is a
  `repark-error` field (recommended there).
