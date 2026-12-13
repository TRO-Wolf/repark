# map — repark-parser-spark/src/parse/command

The command grammar's notes (unit P5): DDL and every other statement that is not a query or a row change. The
crate's contract is [../../../CONTRACT.md](../../../CONTRACT.md); the other grammars' notes are in [../map.md](../map.md).
Measured on Spark 4.1.2 with Iceberg 1.11.0's SQL extension on 2026-12-07; the fixture rows hold the provenance.

## Measured (whole corpus, ANSI on and off)

All 142,215 statements: 250,512 pairs tree-equal with every span (60,994 of the P5 slice's 87,982, the 612 Iceberg
texts and the 57 `EXPLAIN`s of a row change among them), 3,012 refused by both with Spark's condition; by design
30,610 `*_NS` extension types, 92 script transforms, 12 `${..}` substitutions; outside 192 (95 SQL scripts, one
`SET TIME ZONE LOCAL`); 0 differ. Depth on a 2 MiB debug stack: 1,894 `ARRAY<` and 379 `STRUCT<` levels in a column
list, 473 `MAP<` in `ADD COLUMN`, 629 parentheses and 118 subqueries in a view's or `CTAS` query, 43 `EXPLAIN`s; one
more is `FAILED_TO_PARSE_TOO_COMPLEX`.

## Layout

Recursive descent, entered from `query.rs` (`statement_body`: a row change, else a command, else a query; one
past all three is the syntax error Spark gives at the first word). A command weighs 4 units, an `EXPLAIN` 40
more (`EXPLAIN_WEIGHT`: 475 nested `EXPLAIN`s overflowed a 2 MiB debug stack; 43 fit now).

| File | Holds |
|---|---|
| `../command.rs` | The dispatcher on the first word; `DROP`, `USE`, `EXPLAIN`, `CACHE`, `UNCACHE`, `CLEAR CACHE`, `ANALYZE`, `REFRESH`, `TRUNCATE`, `[MSCK] REPAIR`, `CALL`, `COMMENT ON`; shared pieces (`name_reference` = `identifierReference`, `if_exists`, `if_not_exists`, `optional_partition`). |
| `table.rs` | `CREATE`/`REPLACE` dispatch; `CREATE [TEMPORARY] [EXTERNAL] TABLE`, `REPLACE TABLE`, `CREATE OR REPLACE TABLE`, `.. AS query`, `.. LIKE`; column definitions, the clause loop, partition transforms, `CLUSTERED BY`, the builder's checks. |
| `view.rs` | `CREATE [OR REPLACE] [[GLOBAL] TEMPORARY] VIEW`, `CREATE TEMPORARY VIEW .. USING`, `WITH SCHEMA`. |
| `alter.rs` | `CREATE NAMESPACE`; `ALTER NAMESPACE`, `ALTER VIEW`, `ALTER TABLE` (every Spark alternative); the reserved-property checks. On a syntax error `ALTER TABLE` is read once more with the Iceberg grammar. |
| `iceberg.rs` | Iceberg's statements: `ADD`/`DROP`/`REPLACE PARTITION FIELD`, `WRITE ..`, `SET`/`DROP IDENTIFIER FIELDS`, `CREATE`/`REPLACE` and `DROP` `BRANCH`/`TAG`. |
| `show.rs` | `SHOW ..` and `DESC`/`DESCRIBE ..`. |
| `config.rs` | `SET` and `RESET`: the raw-text rules, `SET TIME ZONE`, `SET CATALOG`. |
| `routine.rs` | `CREATE FUNCTION` (class and SQL), `DECLARE`, `SET VARIABLE`, `EXECUTE IMMEDIATE`. |
| `tests.rs` | Raw-text cells, the mutant killers, the depth limits on a 2 MiB stack. |

## How a command reaches the plan spec

A command is one `StatementKind` (`Drop`, `CreateTable`, `AlterTable` with its action, `Show` with its subject,
...). Spark's builders add constants a plan spec does not hold (the command name an `UnresolvedTable` carries,
`allowTemp`, an empty `OptionList`, `isAnalyzed`); the comparison derives them from the kind. Where Spark's builder
rewrites what was written, the plan spec holds Spark's result: partition columns join the columns and become
identity transforms; `CLUSTERED BY (c) INTO n BUCKETS` is the transform `bucket(n, c)` (`SORTED BY` is its
`within_group`), as in Spark's tree; `SHOW FUNCTIONS LIKE a.b` is namespace `a`, pattern `b`; `CREATE TEMPORARY
TABLE .. USING` is the temporary view Spark builds, its `LOCATION` an option `path`. Where it does not, the plan
spec holds what was written and the comparison applies Spark's rule: an `OPTIONS` `path` becomes the location, a
view's default schema binding and `WITH SCHEMA EVOLUTION` with a column list are the analyzer's, a comment
`IS NULL` is no comment. The Iceberg statements are `AlterTableAction` variants only the extension builds.

## Raw text (step 0 item 3)

| Statement | Spark keeps | The plan spec |
|---|---|---|
| `SET key = value` | The text after `SET`, Java-trimmed, trailing `;` cut, split at the first `=` by `([a-zA-Z_\d\\.:]+)\s*=([^;]*)`, the value trimmed again: comments, quotes and inner line ends stay (`c -- note`, `'x' 'y'`, `x\ny`); `` `key` ``/`` `value` `` read as quoted names | `ConfigAction::Assign`, `Get`, `List { verbose }`; `RESET` likewise (`Reset { key }`) |
| A view's query | `source(ctx.query)`: from the token after `AS` to the statement's last token, so `(SELECT 1)` keeps its parentheses | The parsed query; the text is cut from the statement by that rule |
| A SQL function | The parameter list, the return type, the body (after `RETURN`) as text | Parsed parameters, `FunctionReturns`, `SqlBody`; Spark's oracle reads its type text back with its own parser |
| `COMMENT ON .. IS` | The unescaped string; `NULL` is `""` | `Comment { comment: Option }` |
| Property lists | Keys as written (dotted names joined, quoted keys unescaped; a key alone takes one string, `'k' 'v'` is key `k` value `v`), values as text, booleans lowercased | `Property { key, value }`, value a string literal |
| `DEFAULT`, `GENERATED` | The expression's text | The expression; the comparison cuts its text |

## Settings (step 0 item 4)

`spark.sql.defaultColumn.enabled` (`default_columns`), `spark.sql.collation.objectLevel.enabled`
(`object_level_collations`) and `spark.sql.legacy.blockCreateTempTableUsingProvider`
(`block_temporary_table_provider`) change what this grammar accepts. `spark.sql.legacy.viewSchemaCompensation` changes
only a view's default binding, which the plan spec leaves to the analyzer. P4's 30 settings change nothing here
beyond the queries inside commands.

## Left outside, behind `refuse::outside` (`OUTSIDE_GRAMMAR`)

SQL scripting (`compoundOrSingleStatement`, `beginEndCompoundBlock`, `compoundBody`, `declareConditionStatement`,
`declareHandlerStatement`, `ifElseStatement`, `whileStatement`, `repeatStatement`, `loopStatement`, `forStatement`,
`caseStatement`, `leaveStatement`, `iterateStatement`): the corpus's 95 scripts all come from Spark's own test file
and all use handlers; the plan spec has no script nodes. Also: table and column constraints, identity columns,
`SKEWED BY`, `ROW FORMAT`/`STORED AS`, `CREATE TABLE .. LIKE .. STORED AS`, `ANALYZE TABLES`, `SHOW PROCEDURES`,
`DESCRIBE PROCEDURE`, `LOAD DATA`, pipeline datasets and flows, `CREATE INDEX`, a SQL function in another
language, and `SET TIME ZONE LOCAL` (Spark reads the JVM's zone; the parser reads no machine state).

## What surprised in Spark's builders

`RENAME COLUMN a TO IDENTIFIER('b')` renames to the text `IDENTIFIER('b')`; `DESC FUNCTION <=` takes two tokens;
`SET VAR = 1` sets a key named `VAR`, and a `SET VAR` that fails falls back to the raw `SET` (but not
`SET VAR IDENTIFIER(..)` under `legacy.identifierClause`, where ANTLR stays in `SET VAR`); a `DEFAULT` with a declared variable type takes the statement's origin;
named `CALL` arguments, `DESCRIBE`'s column and `SET VARIABLE`'s assignments take the statement's origin; a
partition column takes the whole `PARTITIONED BY (..)` list's; Iceberg's `truncate(id, 2)` and `truncate(2, id)` are
one term, and it refuses `bucket(0x4, c)` and `4S` widths; `CREATE TABLE t (with baz)` is a column `with` of the
unknown type `baz`; reserved table and namespace properties are refused at parse.

## Parse errors (unit P6)

The command grammar names the token Spark's prediction names: the word after an `ALTER TABLE` action word
(`ACTION_WORDS` in `alter.rs`), after `DROP TEMPORARY` and `CREATE [OR REPLACE] [GLOBAL] TEMPORARY`; `SHOW <word>` reads
as `SHOW <kind> FUNCTIONS`; `IF NOT` commits to `EXISTS`; `UNSET TBLPROPERTIES` recovers `IF EXISTS` as ANTLR does; the
names of `DROP TABLE`, `DROP VIEW` and `TRUNCATE TABLE` end at a `.` that cannot go on. Builder errors of `DECLARE`,
`SET TIME ZONE`, `SHOW FUNCTIONS`, SQL function parameters and `DESC .. PARTITION` point at the whole statement;
`DESCRIBE .. AS JSON` and a three-part temporary view name at none; an unknown `SHOW .. FUNCTIONS` kind is deferred, as
Spark's builder raises it after the parse. The rules: [../syntax/map.md](../syntax/map.md).
