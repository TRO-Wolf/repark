# map — repark-parser-spark/src/parse

The grammar's notes for the next unit. The crate's contract and its file table are in
[../../map.md](../../map.md). Measured on Spark 4.1.2 on 2026-12-07; the fixture cells hold the provenance.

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
and `:` steps and 3,000 casts and fields (unit T3, `step0`).

**Settings that reach the grammar** (`ParseOptions`): `reserved_keywords` (ANSI and
`enforceReservedKeywords`; also turns `CURRENT_DATE` and friends into builtin calls), `double_quoted_identifiers`
(needs ANSI), the string-literal mode (only plain string constants read it; interval, typed-literal, escape,
comment and `IDENTIFIER('..')` strings are always unescaped, as Spark's `string()` is),
`spark.sql.timestampType`, the session zone (a fixed offset; a region needs zone rules),
`legacy.exponentLiteralAsDecimal`, `legacy.bangEqualsNot`, `legacy.duplicateBetweenInput` (`BETWEEN` as
`>=` and `<=`), `legacy.interval.enabled` (calendar intervals), `legacy.fromDayTimeString.enabled` (the
pre-3.0 day-time reader for `'...' DAY TO SECOND` and the like), `parser.quotedRegexColumnNames`,
`legacy.identifierClause`, `allowNamedFunctionArguments`, `preserveCharVarcharTypeInfo` and
`legacy.charVarcharAsString` (a cast's `CHAR`/`VARCHAR` becomes `STRING` unless preserved), and
`collation.trim.enabled`; for queries `legacy.setopsPrecedence.enabled`, `ansi.relationPrecedence`,
`legacy.parser.havingWithoutGroupByAsWhere`, `operatorPipeSyntaxEnabled` (ordinals, `stableDerivedColumnAlias` and
eager `VALUES` change no plan-spec tree). `from_snapshot` reads those `repark-conf` declares, the rest keep defaults.

**The type grammar** lives here: the parser parses type tokens and builds `repark-types` values through
their constructors, which own the limits (precision, length, SRID, interval ranges). `repark-types`'
own text reader agrees with this parser on 485 of the 503 type texts of the corpus (the 18 others are the
extension types it cannot hold); it duplicates the grammar and should call this crate's rule or retire.

**What surprised in Spark's builders.** `IS [NOT] TRUE` is `<=>` with a literal under `NOT`; `!=` is `NOT(=)`; a
predicate's nodes span only the predicate (`IN (1, 2)`, not `a IN (1, 2)`); simple `CASE` builds `=` nodes
spanning the whole `CASE`; `-1` is one literal (the number rule takes the sign) but `- -1` is a negation of it;
`LIKE ANY` of string literals keeps evaluated patterns (lowered for `ILIKE`), otherwise it is a chain of
`LIKE`s; every column in a lambda body becomes a lambda variable, bound or not; `IDENTIFIER('a')` is a function
call whose single argument names a column, and `IDENTIFIER('t').c` extracts field `c` from it rather than naming
`t.c`; a typed literal or an identifier followed by a double-quoted string is a syntax error with double-quoted
identifiers on; `DATE 'today'`, `TIMESTAMP 'now'`, a time-only `TIMESTAMP '18:00'` and a region zone in a
literal are folded at parse with the clock and zone rules (refused here, see the hand-back); `FIRST(x) OVER w`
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

**The statement hook.** `parse_statement` refuses any statement but a query (and `WITH`/`FROM` before a row
change) with an internal error naming `STATEMENT_HOOK` (`refuse::statement_hook`); units P4 and P5 fill it.
**Origins Spark does not set** come from the enclosing rule: `WHERE`, projection and `HAVING` take the query
specification, a comma join the `FROM` clause, `CUBE`/`ROLLUP` the `GROUP BY`, pipe nodes the query
(`pipe::patch`), `EXISTS` and a `BD` literal their parent (`settle.rs`).

**What surprised in Spark's builders.** A non-predicate `HAVING` is wrapped in `CAST(.. AS BOOLEAN)` (kept plain
here); an unaliased `FROM` subquery's alias and `VALUES`' `colN` are made up (left to the analyzer); a `LATERAL
VIEW` alias is lower-cased; no `REPEATABLE` draws a random seed; `TABLESAMPLE (n ROWS)` is a `Limit`; window
references resolve at parse; `GROUP BY a, b GROUPING SETS (..)` keeps `a, b` (`given`); `IN ((SELECT ..))` is an
`IN` list; `(SELECT 'a', 'b')`, `IN (SELECT 'a')` hold a typed literal `SELECT 'a'` (`typed_row_at`); Spark
evaluates `VALUES` at parse by default, so the oracle turns that off.
