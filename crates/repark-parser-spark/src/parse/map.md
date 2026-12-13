# map — repark-parser-spark/src/parse

The grammar's notes for the next unit. The crate's contract is in [../../CONTRACT.md](../../CONTRACT.md) and its file table is in [../../map.md](../../map.md). Measured on Spark 4.1.2 on 2026-12-07; the fixture cells hold the provenance.

**The parser (P1 and P2)** is recursive descent: `expression` (`AND`/`OR`, built as Spark's balanced trees),
`boolean_operand` (`NOT`, `EXISTS`, then a value and its predicate), `value_expression` (precedence climbing
over `INFIX`: `* / % DIV` 7, `+ - ||` 6, shifts 5, `&` 4, `^` 3, `|` 2, comparisons 1, prefix `- + ~` 8)
and `primary` (constants, special forms, calls, columns, then postfix `COLLATE`, `::`, `:`, `[ ]`, `.`).
`tests/precedence.rs` holds the table; Spark's trees agree on all 1,476 pairs. Errors the builder raises
(`AstBuilder`) are deferred to the end of the parse, as Spark raises them after its parser; a syntax error
found later wins. A text that fails is parsed once more with `NOT` before an operator word (`AND`, `IS`, ...)
read as a column, which is where ANTLR's full-context prediction lands (`not AND desc = 2`).

**The depth limit.** `DEPTH_LIMIT` is 1,900 units of about 1 KB of debug stack: a parenthesis 3, a call,
`CASE`, `CAST` or subscript 4, `NOT`, a prefix, an operator link or an `ARRAY<` 1; a query 4, a relation primary
12, an expression subquery 6 more, a join, set-operation or pipe link 1. On a 2 MiB debug stack: 632
parentheses, 474 calls, 1,897 `NOT`s; 118 nested `FROM` subqueries, 146 scalar subqueries, 473 parenthesized set
operations, 144 parenthesized joins, 1,884 joins, 1,885 comma joins, 1,893 `UNION ALL` branches; one past each is
`FAILED_TO_PARSE_TOO_COMPLEX`. A fresh Spark first failed at 450 parentheses, 230 `FROM` and 550 scalar
subqueries, 1,250 set operations, 325 joins in parentheses, 3,500 `UNION ALL` branches, never on 6,000 joins.

**The plan limit (unit T2).** A unit of `DEPTH_LIMIT` adds at most one group to the printed plan, so the parser's
deepest tree is 1,899 groups (`NOT`, minus, `+`), under half of `repark_error::stack::PLAN_NESTING_LIMIT` (4,096).
`src/parse/tests/plans.rs` parses each construct of the table at its limit on a 2 MiB thread, prints it, reads
it back, compares and clones it through `with_depth`, and drops it. It also holds the relation
(`the_parser_limit_stays_below_half_the_plan_limit`). Not held: the postfix loop (`::`, `.`, `[ ]`, `COLLATE`, `:`)
charged no unit before T3. Since T3 each postfix step (`::`, `[ ]`, `.`, `COLLATE`, `:`) costs one unit (`postfix.rs`,
`POSTFIX_WEIGHT`), and a `:` step two, because it adds two groups to the printed tree. A chain stops with
`FAILED_TO_PARSE_TOO_COMPLEX` at 1,894 to 1,897 steps (`::`, `[ ]`, `.` after a call, `COLLATE`) or 948 (`:`). The
nested subscript's key now costs 1 instead of 2, which keeps it at 632 levels. Spark 4.1.2 in a fresh session first
failed at 1,000 steps for all of them. A finer run for `:` (500 to 1,000 by 50) parsed 900 and failed at 950, so
the table holds 900 for `:`, the deepest Spark was seen to parse. A warmed session parsed 1,000 subscript, `COLLATE`
and `:` steps and 3,000 casts and fields (unit T3, `step0`). `tests.rs` parses a statement with `PLAN_NESTING_LIMIT` (4,096) `OR` terms (`a_statement_with_as_many_operators_as_the_plan_limit_parses`): the type bound does not touch the plan limit.

**Settings that reach the grammar** (`ParseOptions`): `reserved_keywords` (ANSI and
`enforceReservedKeywords`; also turns `CURRENT_DATE` and friends into builtin calls), `double_quoted_identifiers`
(needs ANSI), the string-literal mode (only plain string constants read it; interval, typed-literal, escape,
comment and `IDENTIFIER('..')` strings are always unescaped, as Spark's `string()` is),
`spark.sql.timestampType`, the session zone (any zone Spark reads; a region needs the zone rules, P2b),
`legacy.exponentLiteralAsDecimal`, `legacy.bangEqualsNot`, `legacy.duplicateBetweenInput` (`BETWEEN` as
`>=` and `<=`), `legacy.interval.enabled` (calendar intervals), `legacy.fromDayTimeString.enabled` (the
pre-3.0 day-time reader for `'...' DAY TO SECOND` and the like), `parser.quotedRegexColumnNames`,
`legacy.identifierClause`, `allowNamedFunctionArguments`, `preserveCharVarcharTypeInfo` and
`legacy.charVarcharAsString` (a cast's `CHAR`/`VARCHAR` becomes `STRING` unless preserved), and
`collation.trim.enabled`; for queries `legacy.setopsPrecedence.enabled`, `ansi.relationPrecedence`,
`legacy.parser.havingWithoutGroupByAsWhere`, `operatorPipeSyntaxEnabled` (ordinals, `stableDerivedColumnAlias` and
eager `VALUES` change no plan-spec tree). `from_snapshot` reads those `repark-conf` declares, the rest keep defaults.

**The type grammar** lives here: the parser parses type tokens and builds `repark-types` values through
their constructors, which own the limits (precision, length, SRID, interval ranges). `repark-types`' own text
reader retired in unit P2b; `parse_ddl` is Spark's `DataType.fromDDL` (a data type, else a table schema; the first
error when it is Spark's, else `INVALID_SCHEMA.PARSE_ERROR`). A type text nests at most `repark_types::MAX_NESTING`
(256) array, map and struct levels. The parser counts the levels while it reads a type and checks the deepest once the
outermost type is read, so a text that passes the `DEPTH_LIMIT` units first ends in `REPARK_TYPE_NESTING_TOO_DEEP`,
and one deep enough to spend them still ends in `FAILED_TO_PARSE_TOO_COMPLEX`. `tests/fixtures/trees.txt` cells
c08188, c09284 and c09305 (300, 400 and 450 arrays, Spark reads them) are refused on purpose (`tests/trees.rs`,
`PAST_THE_TYPE_BOUND`).

**Type texts read alone (unit P2b).** `parse_data_type`, `parse_table_schema` and `parse_ddl` follow Spark's error
order as the retired types reader measured it (its 9,288 grid cells now run here). An unclosed comment wins where
Spark's lookahead reached it: a failure at end of input (every entry), a last extra token after a complete type by
the kind of type and token (`datatype::peeks_past`), a final `(`, `!`, `NOT` or `-` after a name. A dashed struct
field's `INVALID_IDENTIFIER` waits: it wins when the parse or its struct completes, or by the measured rule
(`Dashed::wins`). A comment-only text is a syntax error; `PARSE_EMPTY_STATEMENT` only when Java's `trim` leaves
nothing (every entry). A type keyword with a parameter list that is not its own is `UNSUPPORTED_DATATYPE` with the
list; a parameter past Java's `int` is Spark's `NumberFormatException` (`REPARK_TYPE_INTEGER_OUT_OF_RANGE` inside an
internal error) before any range check. A keyword spelled with a non-ASCII letter (`aſ`, `ınt`) used as a name is
`INVALID_IDENTIFIER`. A nested `MAP` level costs 4 units and a `STRUCT` level 5: one unit each overflowed a 2 MiB
stack before the limit.

**What surprised in Spark's builders.** `IS [NOT] TRUE` is `<=>` with a literal under `NOT`; `!=` is `NOT(=)`; a
predicate's nodes span only the predicate (`IN (1, 2)`, not `a IN (1, 2)`); simple `CASE` builds `=` nodes
spanning the whole `CASE`; `-1` is one literal (the number rule takes the sign) but `- -1` is a negation of it;
`LIKE ANY` of string literals keeps evaluated patterns (lowered for `ILIKE`), otherwise it is a chain of
`LIKE`s; every column in a lambda body becomes a lambda variable, bound or not; `IDENTIFIER('a')` is a function
call whose single argument names a column, and `IDENTIFIER('t').c` extracts field `c` from it rather than naming
`t.c`; a typed literal or an identifier followed by a double-quoted string is a syntax error with double-quoted
identifiers on; `DATE 'today'`, `TIMESTAMP 'now'`, a time-only `TIMESTAMP '18:00:00'` and a region zone in a
literal are folded at parse with the clock and zone rules (`zoned.rs`, unit P2b); `FIRST(x) OVER w`
is a plain call, not the `FIRST` special form.

**The query grammar (P3)**, recursive descent: `parse/query.rs` (entries, `WITH`, set operations, result
clauses, subqueries parsed in place), `select.rs` (query specification, FROM-first bodies, hints, `LATERAL
VIEW`, `GROUP BY`, `WINDOW`), `relation.rs` (`FROM`, joins, aliases, time travel, `TABLESAMPLE`, `VALUES`, table
functions, `PIVOT`, `UNPIVOT`), `pipe.rs` (`|>`), `settle.rs`. A plan node carries Spark's origin, often a clause.

| Fact (Spark 4.1.2) | Tree |
|---|---|
| `INTERSECT` over `UNION`/`EXCEPT`/`MINUS`, left-associative; `legacy.setopsPrecedence`: one level | `a U b I c` = `U(a, I(b, c))` |
| Result clauses attach to the whole set operation; a parenthesized branch keeps its own | `Limit(Offset(Sort(SetOp)))` |
| Joins are left-deep; a comma binds first (`ansi.relationPrecedence`: each item first) | `a, b J c` = `J(,(a, b), c)` |
| `LATERAL`: subquery or table function; inner, cross, left outer; no `USING`/`NATURAL` | `Join { lateral }` |
| An alias wins when the rest still parses (`SELECT 1 AND`, `SELECT 1 AS FROM t`); an operator wins when its operand parses (`SELECT 1 AND FROM t`); a table alias is never a strict non-reserved word | ANTLR's choice |

**Commands (P5).** `parse_statement` reads a row change, else a command (`command.rs`), else a query; the command grammar, its
raw-text rules, settings and what it leaves outside (`refuse::outside`, `OUTSIDE_GRAMMAR`) are in
[command/map.md](command/map.md). A directory write's Hive `ROW FORMAT`/`STORED AS` is refused by name (`refuse::hive_storage`).
`EXPLAIN LOGICAL` reads its statement first, so a syntax error inside it wins over `INVALID_STATEMENT_OR_CLAUSE`, as in Spark.
**Origins Spark does not set** come from the enclosing rule: `WHERE`, projection and `HAVING` take the query
specification, a comma join the `FROM` clause, `CUBE`/`ROLLUP` the `GROUP BY`, pipe nodes the query
(`pipe::patch`), `EXISTS` and a `BD` literal their parent (`settle.rs`).

**What surprised in Spark's builders.** A non-predicate `HAVING` is wrapped in `CAST(.. AS BOOLEAN)` (kept plain
here); an unaliased `FROM` subquery's alias and `VALUES`' `colN` are made up (left to the analyzer); a `LATERAL
VIEW` alias is lower-cased; no `REPEATABLE` draws a random seed; `TABLESAMPLE (n ROWS)` is a `Limit`; window
references resolve at parse; `GROUP BY a, b GROUPING SETS (..)` keeps `a, b` (`given`); `IN ((SELECT ..))` is an
`IN` list; `(SELECT 'a', 'b')`, `IN (SELECT 'a')` hold a typed literal `SELECT 'a'` (`typed_row_at`); Spark
evaluates `VALUES` at parse by default, so the oracle turns that off.

**The row-change grammar (P4)**, recursive descent: `parse/change.rs` (the statement entry ahead of the query
route: `WITH` before a row change, `FROM` before inserts, every `INSERT` form, the partition spec, `DELETE`,
`UPDATE`, a row change's table alias, `SET` lists) and `change/merge.rs` (`MERGE`, its clauses, their order and the
builder's checks). A `WITH` or `FROM` that turns out to start a query rewinds (`checkpoint`, `restore`).

| Construct (step 0, items 2 and 3) | Spark 4.1.2 | Plan spec, with Spark's origins |
|---|---|---|
| `INSERT INTO`/`OVERWRITE`, `REPLACE WHERE`, `OVERWRITE DIRECTORY` | `InsertIntoStatement`, `OverwriteByExpression`, `InsertIntoDir` | `Insert`; target `Table { table }` (its options) or `Directory`; span: the `INSERT ..` clause, the query outside it |
| `INSERT` clauses | `IF NOT EXISTS` only after an `OVERWRITE` partition (`INTO`: `INVALID_STATEMENT_OR_CLAUSE`; dynamic key: `_LEGACY_ERROR_TEMP_0035`); `BY NAME` or a column list; `REPLACE WHERE` only on `INTO`, with neither | Fields of `Insert` |
| Partition spec | Strings cast with the session zone (`NULL` stays null); `DEFAULT`: `REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION`; a repeated key `DUPLICATE_KEY`, case-folded unless `caseSensitive`; a marker `_LEGACY_ERROR_TEMP_3222` | The literal as written, with its span; the text is the analyzer's |
| Directory | A path or an `OPTIONS` path, one (`_LEGACY_ERROR_TEMP_0049`); `LOCAL` only with `file` (`LOCAL_MUST_WITH_SCHEMA_FILE`), a `file:` location | `Directory` as written |
| `FROM s INSERT .. INSERT ..`; `WITH` before a row change | `Union` of inserts (one body: the insert); `UnresolvedWith` | `MultiInsert`, each source over a copy of `FROM`; `StatementKind::With` |
| `DELETE` | `DeleteFromTable`; no `WHERE` is `Literal.TrueLiteral`, which `WHERE true` also is | `Delete`, `None` or the literal as written |
| `UPDATE` | `UpdateTable`; a `SET` target is a multipart name (`(a, b) =`, `*`, `FROM` are syntax errors) | `Update`; each assignment and its key take the whole `SET` list's span |
| Conditions and values | Any expression, every subquery kind, nested; `DEFAULT` is a column named `DEFAULT`; `EXISTS` takes the statement's or `SET` list's origin | As written |
| `MERGE` | `MergeIntoTable` with matched, not matched (`BY TARGET`), by-source lists, in that order (out of order: a syntax error at the first word that cannot continue) | `Merge`, clauses in written order; actions, both aliases and an `INSERT`'s assignments take the statement's span |
| `MERGE` clauses | Any number of each kind; only the last of a kind may omit its condition (`NON_LAST_*`); none: `MERGE_WITHOUT_WHEN`; matched: `DELETE`, `UPDATE SET *`, `UPDATE SET ..`; not matched: `INSERT *`, `INSERT (..) VALUES (..)` (counts differ: `_LEGACY_ERROR_TEMP_0006`); by source: `DELETE`, `UPDATE SET ..` | `MergeClause` with `MergeWhen`, `MergeAction` |
| Target or source alias | `SubqueryAlias`; `AS? name`, a column list is `COLUMN_ALIASES_NOT_ALLOWED`; `WHERE`, `SET`, `AS` are names when the rest still parses (`DELETE FROM t AS`) | `Alias` with the statement's span |
| Write privileges | `__required_write_privileges__` in the target's options | Not kept: the analyzer's |

The builder's errors are deferred in Spark's visiting order: an insert's query before its clause, a merge target's
alias after the clause checks. Settings: `caseSensitive` reaches the grammar; `legacy.keepPartitionSpecAsStringLiteral`,
`legacy.parseNullPartitionSpecAsStringLiteral` and the session zone change only Spark's partition strings, and eager
inline tables only `VALUES` (the comparison applies them; the tree here does not change).

**Depth (P4).** A `WHERE` clause weighs 5 units (`select.rs`, `WHERE_WEIGHT`): before it, `IN` subqueries nested in
`WHERE` clauses overflowed a 2 MiB debug stack at 140 levels, under the limit of 157. Now the limit is 111 levels for
`IN` and `EXISTS`, 99 for scalar subqueries in `WHERE`, 110 in a `MERGE` clause condition, and one past each is
`FAILED_TO_PARSE_TOO_COMPLEX`. A row change weighs 4, a `MERGE` clause 3; a `MERGE` of 2,001 clauses parses, prints
and reads back on 2 MiB.

**What surprised in Spark's builders (P4).** `DELETE FROM t` and `DELETE FROM t WHERE true` are one tree; an
insert's span stops before its query; partition values are strings cast at parse; `IN (SELECT +1)`, `IN (SELECT
-1)`, `IN (SELECT (1))` are expression lists (`SELECT` is a column or a function: ANTLR's first alternative that
parses), and with reserved keywords Spark refuses them; `.. VALUES (3) AS (c)` names the table `as`; `INSERT
OVERWRITE LOCAL DIRECTORY` sets a `file:` location and `isLocal` false.

**Parse errors (P6).** Which token a syntax error names and its hint, the builder errors' contexts and the position
rules are in [syntax/map.md](syntax/map.md); `INTERVAL` and a bare number with no unit is named at the token after it;
`BETWEEN` before a literal or a plain name is the predicate (`Parser::word_operator_at`).
