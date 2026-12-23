# Decimal literals in `F.expr` text: measurement, cause and design

Date: 2026-12-22. Base: `staging` at `af4b486b4`. Cards:
[FEXPR-DECIMAL-LITERAL-1](../../task/roadmap/mid-term/decimal-common-type-1-side/fexpr-decimal-literal-1-card-2026-11-17.md),
folded into [DOUBLE-DECIMAL-DATAFRAME-1](../../task/roadmap/mid-term/double-decimal-dataframe-1-card-2026-11-13.md).

## Defect

`df.filter(F.expr("d = 0.1 + 0.2"))` dropped the row Spark keeps, for `d` a `DECIMAL(10,2)` 0.30 and
for `d` a `DOUBLE` 0.3, in both ANSI modes. A write through that filter stored no row and raised no
error. The same text through `session.sql`, `selectExpr` and `df.filter("...")` kept the row.

## Cause

`F.expr` parses its text in a process-wide context of its own (`build_expr_context` in
`crates/repark-python/src/column/expr_build.rs`). The Spark door sets `sql_parser.parse_float_as_decimal`.
That context did not, so an unsuffixed `0.1` was a `DOUBLE` and `0.1 + 0.2` was `0.30000000000000004`.

Setting the flag alone is not a fix. Three measurements say why:

1. **`F.expr` was right elsewhere because its literal was a `DOUBLE`.** With the flag and the door's existing decimal
   rule, 139 of the 5,802 answers in the tables below left Spark: FLOAT arithmetic, a STRING beside a decimal
   literal, `pow`, `CAST(0.0 AS BOOLEAN)` and the nullability of `CAST(1.75 AS INT)`. Sweeps over every Spark
   function that accepts a decimal argument added `try_*`, `mod`, `pmod`, one-argument `bround`, `LIKE`, map lookups
   and `format_string`. `session.sql` was wrong or refused in the same places.
2. **The context analyzes text without columns itself**, with its own rule order and as if ANSI were on. It folded
   `CAST(1.255D AS DECIMAL(10,2))` to 1.25 before the rule that rounds the double's text could see it.
3. **The same column can go to a frame of the native door.** `repark.sql()` types `0.1` as a `DOUBLE` and runs none of
   the Spark rules. There a decimal literal made `db = 0.3` match 0.30000000000000004.

## Callers

Expression text reaches that context through one native function, `PyColumn::sql`, and one facade
function, `functions.expr`. The reader's partition helper (`session/reader_support.py`) calls
`functions.expr` with quoted text only. Every method that takes a `Column` therefore receives the literal
as that context typed it. Measured with a decimal literal in the text, against Spark, both ANSI modes:

| Seat | Before | After |
|---|---|---|
| `select`, `withColumn`, `withColumns`, `Column` operators, `Column.cast`, `Column.isin` | wrong type or value | equal |
| `filter`, `where`, `Column ==`, with a hint | wrong rows | equal |
| `F.when`/`otherwise`, `F.coalesce`, `F.greatest`, `F.array`, `F.transform` body | wrong type | equal |
| `agg`, `F.sum(F.expr(...))`, `groupBy` key, `groupBy().agg`, filter over an aggregate | wrong type or refused | equal |
| `rollup`, `cube`, `orderBy`, `sort`, `sortWithinPartitions`, `repartition`, `Column.between`, `dropDuplicates` | equal rows | equal |
| Window text, `over`, `partitionBy`, `orderBy` of a window | wrong type in the value seats | equal |
| `union`, `unpivot`, temp view, Parquet write | wrong type | equal |
| `writeTo` create and append, `saveAsTable` | wrong rows or stored type | equal |
| `join(on=...)`, `mergeInto` condition, clause and assignment | equal | equal |
| `writeTo.overwrite(condition)` | both refuse | both refuse |

`join`, `mergeInto` and `REPLACE WHERE` rebuild SQL text from the column and run it through the session,
so they were right before. `selectExpr` and a string filter never enter this context: `selectExpr` runs
through the session, and a string filter parses with the frame's own state.

Two seats refuse before and after for reasons without a link to the literal: a struct field selected
by a dotted name after `F.struct(...).alias`, and `pivot` with an `F.expr` aggregate.

## Design

**The text is typed once, and the frame decides how it is read.**
`crates/repark-python/src/column/text_numbers.rs` holds both steps.

1. *Parsing.* The context now parses an unsuffixed number as a decimal. Text that holds a decimal is no longer
   analyzed there. It takes the path that text with columns always took: the parsed expression goes to the frame,
   and the frame's session types it with its own rules and its own ANSI mode. Each such number carries a tag in its literal's
   metadata. Column discovery is unchanged. A placeholder column is still a nullable string.
2. *Binding.* `bound_column` and `bound_projection` are the two functions that bind a column to a frame, and
   `lateral_join` binds its condition itself. All three read the tag. A frame of the Spark door drops it and keeps the decimal. A frame
   of the native door turns the number back into the `DOUBLE` it was, negative zero included. For text without columns the native
   frame also gets back the form this context used to analyze, so its answers do not change.

Every seat of the table above binds through these functions, so the fix covers the class. The analyzer rules of the `F.expr`
context and their order are unchanged, so text without a decimal cannot move on either door.

**One rule gives a decimal's neighbour its Spark type.** On the Spark door, `spark_decimal_float_widen` already cast a
decimal beside a `DOUBLE` in comparisons and in functions that unify their arguments.
`crates/repark-spark/src/extension/decimal_operands.rs` adds the operands it left to DataFusion:

| Operands | Rewrite |
|---|---|
| decimal and FLOAT in `+ - * / %` | the decimal as `DOUBLE` |
| decimal and STRING compared, also in `BETWEEN`, `CASE x WHEN`, `nullif` and join keys | both as `DOUBLE` |
| decimal and STRING unified in `IN`, `CASE` results, `coalesce`, `if`, `nvl2`, `array`, `map`, `IN (subquery)` | all as `DOUBLE` with ANSI on, all as `STRING` with ANSI off |
| `pow`, `power` | decimals as `DOUBLE` |
| `mod`, `pmod` with a FLOAT or DOUBLE | the decimal as `DOUBLE`; with ANSI on a zero divisor raises |
| `try_*` with an integer | the integer as a decimal of its digits |
| `CAST(decimal AS BOOLEAN)` | `decimal <> 0` |
| `LIKE`, `ILIKE`, `format_string`, `printf` | the decimal as `STRING` |
| `map[key]` where either side is a decimal | the key as the map's key type, looked up with `element_at` |

It runs inside the existing rule's bottom-up pass, not as a rule of its own. An operand such as
`coalesce(db, 0.0)` gets its final type from that pass, and a separate pass before it read the old type:
`map(coalesce(db, 0.0), 'a')[0.3]` then compared a decimal key with a double one.

Three kernels changed with it. One-argument `bround` of a decimal declared the input's scale and stored a
value of scale 0, so `bround(2.5)` answered 0.2. `try_mod` had no decimal form. `try_*` refused a decimal
beside text. A multi-row `VALUES` in `F.expr` text that holds decimal numbers now goes to the
session's `VALUES` typing, as one that mixes decimals and doubles already did.

**What this changes on `session.sql`, `selectExpr` and string filters.** That rule belongs to the door, so
those routes move too, in the operand pairs above only. In every measured cell that moved, they were
wrong or refused before. No cell where they agreed with Spark moved. `format_string('%.2f', <decimal>)`
answered and now refuses, as Spark does. The native door does not run this rule.

An alternative kept the operand rules out of `session.sql` by applying them to `F.expr` literals only. It was rejected: the
column's type is unknown when the text is parsed, so the session's rule has to decide in any case, and it would have
kept `bround(2.5)` = 0.2 and `try_add(1.5, 2)` = 3 on the SQL route.

## The two further cases

| Text | Spark | Before | After | Cause |
|---|---|---|---|---|
| `CAST(coalesce(CAST(-0.0 AS DOUBLE), 0.0) AS DOUBLE)` | 0.0 | -0.0 | 0.0 | the literal's type: `-0.0` is a decimal in Spark and has no signed zero |
| `CAST(1.255D AS DECIMAL(10,2))` | 1.26 | 1.25 | 1.26 | cause 2 above: this context folded the cast in its own order |

The second has a cause of its own. It is fixed by the same step: text that holds a decimal, here the cast's target, is
now analyzed by the session.

## `df.na.fill` on a DECIMAL column, measured and not changed

`d DECIMAL(10,2)` with 0.30 and a NULL, both ANSI modes alike unless noted.

| Call | Spark 4.1.2 | RePark on the base |
|---|---|---|
| `na.fill(1.255)`, `fillna({'d': 1.255})` | `decimal(10,2)`, 1.26 | `double`, 1.255 |
| `na.fill(1.005)` | `decimal(10,2)`, 1.01 | `double`, 1.005 |
| `na.fill(2)` | `decimal(10,2)`, 2.00 | `decimal(12,2)`, 2.00 |
| `na.fill(123456789.5)` | ANSI on refuses, off NULL | `double`, 123456789.5 |

The whole column becomes `double`, so 0.30 reads 0.3. The card's `decimal(30,15)` is no longer the answer.

## Stores of a value the rule retypes (fix round 1)

**Defect.** With the operand rule, `f * 1.1` over a FLOAT column is a `DOUBLE`, as in Spark. Stored into a FLOAT column, it
failed with an internal error in three shapes: `UPDATE t SET f = f * 1.1` without a filter (`arguments need to have the
same data type`; merge-on-read `column types must match schema types`), `INSERT INTO t (n, f) SELECT n + 10, f * 1.1 FROM t`
(`cannot convert text Float64 into byte Float32`) and `writeTo(t).append()` of a frame with `F.expr("f * 1.1")`. Staging and
Spark store `1.65` as FLOAT.

**Cause.** Planning decides the store before the analyzer runs. `insert_to_plan` and `update_to_plan` add a cast to
the column's type only where the value's type differs from it, and before analysis `f * 1.1` is still FLOAT, so no cast
is added. The rule then makes the value `DOUBLE`, and nothing casts it back:

| Statement | Plan after analysis | Result |
|---|---|---|
| `INSERT INTO u (n, f) SELECT n + 10, f * 1.1 FROM u` (`f FLOAT`) | `Dml: Insert Into u` over `Projection: …, CAST(u.f AS Float64) * Float64(1.1) AS f, …` | internal error in `UuidTextToBytesExec` |
| `INSERT INTO u (n, g) SELECT n + 10, f * 1.1 FROM u` (`g DOUBLE`) | `Dml: Insert Into u` over `Projection: …, CAST(CAST(u.f AS Float64) * Float64(1.1) AS Float64) AS g` | stores |

`UPDATE u SET f = f * 1.1` and the same statement with `WHERE n > 0` have the same plan (`Dml: Update` over
`Projection: …, CAST(u.f AS Float64) * Float64(1.1) AS f`). The filtered one ran because the Spark door sends an
`UPDATE` with a scalar filter to its own path (`predicate_dml::plain`), which analyzes the projection and casts every
batch to the table. Without a filter, or with `WHERE true`, the statement goes to `IcebergUpdateExec`, which takes the
plan as it is. `writeTo().append()` registers the frame as a view and runs `INSERT INTO t (…) SELECT … FROM view`. The
view holds the `F.expr` column unanalyzed, still FLOAT, so the INSERT adds no cast. `selectExpr` and `session.sql`
frames arrive analyzed, as `DOUBLE`, and got a cast.

The same order broke three gates and one rule that judge a value before the rule runs:

- the Spark door's `UPDATE` gate (`crates/repark-spark/src/update_cast.rs`) and the `MERGE` `UPDATE SET` and `INSERT`
  gates (`crates/repark-iceberg/src/write/merge/insert.rs`) read the type of an unanalyzed probe. With ANSI on,
  `CASE WHEN n > 2 THEN s ELSE d END` is `DOUBLE` in Spark and was refused as `STRING`. With ANSI off,
  `coalesce(d, s)` is `STRING` in Spark, which refuses it into a numeric column, and was stored as the decimal it was
  before the rule;
- `spark_float_stringify` runs before the rule and picks a kernel by the old type. `CAST(try_divide(i, e) AS STRING)`
  became the float formatter, and the rule then made its argument `decimal(37,21)`: `'__repark_float_to_string__'
  expects a FLOAT or DOUBLE argument`, in a plain `SELECT` as in every store into a STRING column. `CAST(x AS FLOAT)` of
  that `CASE` became the Java text parser, and the rule made its argument `DOUBLE`: `'__repark_parse_java' got a
  non-string argument of type Float64`. On staging that `INSERT` stored Spark's values.

**Fix.**

1. `crates/repark-spark/src/extension/decimal_store.rs`. The rule records the types of every store's input before it
   rewrites the plan. Where it changed one, it casts the value back to the recorded type, which is the column's.
2. `refit_float_kernel` (`crates/repark-functions/src/java_double/retyped.rs`), called by the rule on every expression
   it visits. A float formatter whose argument is no longer FLOAT or DOUBLE becomes a cast to text; a Java text parser
   whose argument is no longer text becomes a cast; a float `format_string` whose value is no longer a float becomes the
   `format_string` call again; a cast to text whose operand is now a float takes the Java formatter, as
   `spark_float_stringify` would have chosen. The store cast of step 1 goes through the same function.
3. `retyped_outputs` and `settled_fields` (`crates/repark-iceberg/src/write/operand_types.rs`) run the session's
   operand rule over a gate's probe and report each output it retypes. The three gates judge that type, and the Spark
   door's `UPDATE` gate counts a retyped value as reliable.

A store whose value the rule does not retype keeps its plan. The rule's name is now the shared constant `OPERAND_RULE`.

**Every door that stores a value**, built from the store paths in the code, each measured against Spark 4.1.2 in both
ANSI modes by `python/repark/tests/writes/test_fexpr_decimal_store_1.py`:

| Door | Path | What casts a value the rule retyped | Cells |
|---|---|---|---|
| `INSERT INTO … SELECT`, all columns in order or a column list | DataFusion's `Dml: Insert` | `decimal_store`, then the INSERT gates | `insert select`, `insert positional`, regression |
| `INSERT INTO … VALUES` | `Dml: Insert` over typed `VALUES` | `decimal_store` | `insert values` |
| `INSERT INTO … BY NAME` | the stage of the door (`conform_stage`), which analyzes first | the stage | `insert by name` |
| `INSERT OVERWRITE` | the overwrite stage | the stage | `insert overwrite`, regression |
| `INSERT INTO … REPLACE WHERE` | the overwrite stage | the stage | `replace where` |
| `UPDATE` without a filter or with `WHERE true`, copy-on-write and merge-on-read | `Dml: Update`, `IcebergUpdateExec` | `decimal_store`; the `UPDATE` gate judges the settled type | `update`, regression |
| `UPDATE` with a scalar filter | `predicate_dml::plain` | the door's own analysis and batch cast; the same gate | `update where`, regression |
| `MERGE` matched `UPDATE SET` | `merge::insert::update_rows_checked` | the `UPDATE SET` gate judges the settled type; the stage casts | `merge update`, regression |
| `MERGE` not matched `INSERT` | the `MERGE INSERT` stage | the `INSERT` gate judges the settled type; the stage casts | `merge insert` |
| CTAS, RTAS | a new table | none: the column takes the analyzed type, `double` for FLOAT arithmetic | `ctas`, `rtas` |
| `writeTo().append()`, `insertInto`, `saveAsTable` in append mode | the frame as a view, then `INSERT INTO t (…) SELECT … FROM view` | `decimal_store` | writers |
| `writeTo().overwrite()`, `overwritePartitions()`, `insertInto(overwrite=True)` | the overwrite stage | the stage | writers |
| `writeTo().create()`, `replace()`, `createOrReplace()`, `saveAsTable` of a new table and in overwrite mode | a new table, `double` as in Spark | none | writers |
| the micro-batch sink | `conform_table_frame` with `MicroBatchAppend` | the stage | `crates/repark-spark/tests/writes/decimal_float_store.rs` (`readStream` is not offered in Python) |

Each writer takes a column from `F.expr`, `selectExpr` and `session.sql`.

**Every type the rule changes, against every column type.** The rows are the result types the rule produces where
staging produced another, read from `decimal_operands.rs`, with `nullif` as a control. "Old" is staging's type. Each
cell is what Spark 4.1.2 stores into a column of that type through `UPDATE` (the first of four rows), ANSI on / off;
"refuses" is `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`. The same pair is measured through every door above, in
format versions 2 and 3, copy-on-write and merge-on-read and on a partitioned table: 1,952 cells over both modes. RePark
stores or refuses as Spark in all but the cells counted in a cell.

| Expression | Old type | Rule's type, ANSI on / off | FLOAT | DOUBLE | DECIMAL(10,2) | INT | BIGINT | STRING |
|---|---|---|---|---|---|---|---|---|
| `f * 1.1` | float | double / double | 1.649999976158142 / 1.649999976158142 | 1.6500000000000001 / 1.6500000000000001 | 1.65 / 1.65 | 1 / 1 | 1 / 1 | '1.6500000000000001' / '1.6500000000000001' |
| `f + d` | float | double / double | 3.0 / 3.0 | 3.0 / 3.0 | 3.00 / 3.00 | 3 / 3 | 3 / 3 | '3.0' / '3.0' |
| `f - 0.5` | float | double / double | 1.0 / 1.0 | 1.0 / 1.0 | 1.00 / 1.00 | 1 / 1 | 1 / 1 | '1.0' / '1.0' |
| `f / 2.5` | float | double / double | 0.6000000238418579 / 0.6000000238418579 | 0.6 / 0.6 | 0.60 / 0.60 | 0 / 0 | 0 / 0 | '0.6' / '0.6' |
| `f % 0.7` | float | double / double | 0.10000000149011612 / 0.10000000149011612 | 0.10000000000000009 / 0.10000000000000009 | 0.10 / 0.10 | 0 / 0 | 0 / 0 | '0.10000000000000009' / '0.10000000000000009' |
| `e * f` | float | double / double | 3.75 / 3.75 | 3.75 / 3.75 | 3.75 / 3.75 | 3 / 3 | 3 / 3 | '3.75' / '3.75' |
| `abs(f * 1.1)` | float | double / double | 1.649999976158142 / 1.649999976158142 | 1.6500000000000001 / 1.6500000000000001 | 1.65 / 1.65 | 1 / 1 | 1 / 1 | '1.6500000000000001' / '1.6500000000000001' |
| `CASE WHEN f > 0.1 THEN f * 1.1 ELSE f END` | float | double / double | 1.649999976158142 / 1.649999976158142 | 1.6500000000000001 / 1.6500000000000001 | 1.65 / 1.65 | 1 / 1 | 1 / 1 | '1.6500000000000001' / '1.6500000000000001' |
| `pow(d, 2)` | decimal(10,2) | double / double | 2.25 / 2.25 | 2.25 / 2.25 | 2.25 / 2.25 | 2 / 2 | 2 / 2 | '2.25' / '2.25' |
| `power(abs(e), 0.5)` | decimal(20,6) | double / double | 1.5811388492584229 / 1.5811388492584229 | 1.5811388300841898 / 1.5811388300841898 | 1.58 / 1.58 | 1 / 1 | 1 / 1 | '1.5811388300841898' / '1.5811388300841898' |
| `mod(d, f)` | decimal(15,7) | double / double | 0.0 / 0.0 | 0.0 / 0.0 | 0.00 / 0.00 | 0 / 0 | 0 / 0 | '0.0' / '0.0' |
| `pmod(e, g)` | decimal(30,15) | double / double | 1.0 / 1.0 | 1.0 / 1.0 | 1.00 / 1.00 | 1 / 1 | 1 / 1 | '1.0' / '1.0' |
| `coalesce(d, s)` | decimal(10,2) | double / string | 1.5 / refuses | 1.5 / refuses | 1.50 / refuses | 1 / refuses | 1 / refuses | '1.5' / '1.50' |
| `CASE WHEN n > 2 THEN s ELSE d END` | string | double / string | 1.5 / refuses (5/13 unlike) | 1.5 / refuses (1/2 unlike) | 1.50 / refuses (1/2 unlike) | 1 / refuses | 1 / refuses | '1.5' / '1.50' |
| `if(n > 2, s, e)` | decimal(20,6) | double / string | 2.5 / refuses | 2.5 / refuses | 2.50 / refuses (1/2 unlike) | 2 / refuses | 2 / refuses | '2.5' / '2.500000' |
| `element_at(array(d, s), 1)` | decimal(10,2) | double / string | 1.5 / refuses | 1.5 / refuses | 1.50 / refuses (1/2 unlike) | 1 / refuses | 1 / refuses | '1.5' / '1.50' |
| `nullif(d, s)` | decimal(10,2) | decimal(10,2) / decimal(10,2) | NULL / NULL | NULL / NULL | NULL / NULL | NULL / NULL | NULL / NULL | NULL / NULL |
| `try_add(i, 1.5)` | int | decimal(12,1) / decimal(12,1) | 3.5 / 3.5 | 3.5 / 3.5 | 3.50 / 3.50 | 3 / 3 | 3 / 3 | '3.5' / '3.5' |
| `try_subtract(l, d)` | bigint | decimal(23,2) / decimal(23,2) | 1.5 / 1.5 | 1.5 / 1.5 | 1.50 / 1.50 | 1 / 1 | 1 / 1 | '1.50' / '1.50' |
| `try_multiply(d, i)` | int | decimal(21,2) / decimal(21,2) | 3.0 / 3.0 | 3.0 / 3.0 | 3.00 / 3.00 | 3 / 3 | 3 / 3 | '3.00' / '3.00' |
| `try_divide(i, e)` | double | decimal(37,21) / decimal(37,21) | 0.800000011920929 / 0.800000011920929 | 0.8 (3/13 unlike) / 0.8 (3/13 unlike) | 0.80 / 0.80 | 0 / 0 | 0 / 0 | '0.800000000000000000000' / '0.800000000000000000000' |
| `try_mod(d, i)` | int | decimal(10,2) / decimal(10,2) | 1.5 / 1.5 | 1.5 / 1.5 | 1.50 / 1.50 | 1 / 1 | 1 / 1 | '1.50' / '1.50' |

The 15 cells that differ, all as on staging:

- `try_divide(i, e)` into DOUBLE through `UPDATE … WHERE`, `MERGE` update and `MERGE` insert, both modes (6): RePark
  stores `-1.2499996875000783` where Spark stores `-1.249999687500078`. RePark turns a decimal into a double by dividing
  by a power of ten, which is not correctly rounded; `SELECT CAST(CAST(-1.249999687500078124980 AS DECIMAL(37,21)) AS
  DOUBLE)` gives the same digit. Proposed card DECIMAL-TO-DOUBLE-1.
- ANSI off, `CASE WHEN n > 2 THEN s ELSE d END`, which is STRING before and after the rule: `INSERT … SELECT` into
  FLOAT or DOUBLE stores the parsed text (6), and `UPDATE` into DECIMAL stores it (1, whose rows the next two cells of
  that table then read back). Spark refuses. This is
  [STRING-CAST-SILENT-1](../../task/roadmap/mid-term/string-cast-silent-1-card-2026-11-16.md).

`CAST(x AS STRING)` of every expression in the table answers Spark's text in both modes; it raised for
`try_divide(i, e)` before this round.

**Values past the column's type.** Spark refuses with `CAST_OVERFLOW_IN_TABLE_INSERT` in both modes, and RePark refuses
every such statement: `try_add(i, 1.5)` of `2147483647` into INT through `UPDATE`, `UPDATE … WHERE` and `INSERT …
SELECT`, `pow(d, 2)` of `99999999.99` into INT, `f * 1.1` of `3.3e38` into BIGINT and into DECIMAL(10,2). Into DECIMAL
the error is Arrow's `Cannot cast to Decimal128(10, 2). Overflowing on 3.629999962030984e38`, not Spark's class; staging
gives the same for a FLOAT column stored into DECIMAL. `f * 1.1` of `3.3e38` into FLOAT stores `Infinity`, as Spark does.

**A refused store leaves no file.** Spark refuses a stored value past the column's type with
`CAST_OVERFLOW_IN_TABLE_INSERT` in both ANSI modes, for example `try_add(i, 1.5)` of `2147483647` into an INT column, and
so does RePark. The error comes while rows are written, so a data file can already exist. Traced with `strace` over
UPDATE without and with a filter, INSERT … SELECT and MERGE, copy-on-write, merge-on-read and a partitioned table, with
the default batch and with one row per batch (24 runs): a refused statement had created none to three data files when
the error came. The statement's write attempt (`Table::begin_write`, `vendor/iceberg-rust/crates/io/src/write_attempt.rs`)
deleted every one of them before the statement returned, and the table's files were the same before and after.

**Planning cost.** The rule's candidate test looked up the operand types of every comparison and arithmetic node, also
in a plan that holds no decimal. It now first asks whether any expression of the node can reach a decimal
(`may_hold_decimal` in `decimal_operands.rs`: a column, literal or cast of a decimal type, any function call, or a
column it cannot resolve) and stops there when none can. Release builds of staging (`7f1acdf6e`), of the pull request
before this round (`b815fd7c9`) and after it, planning time in ms by `planscreen.py`, median of six alternating rounds
(lowest in brackets):

| Plan | Staging | Before | After |
|---|---:|---:|---:|
| filter of 800 integer predicates, `i <> 100 AND i <> 101 …` | 715.1 (709.9) | 713.2 (709.4) | 712.4 (708.6) |
| filter of 800 text predicates, `t <> 'x0' AND …` | 826.9 (819.7) | 822.3 (811.6) | 815.1 (812.5) |
| filter of 800 decimal predicates, `d <> 0.05 AND d <> 1.15 …` | 545.0 (544.2) | 542.9 (538.1) | 548.9 (545.7) |
| projection of 800 integer products, `i * 0, i * 1 …` | 456.1 (449.8) | 447.0 (443.6) | 450.3 (448.9) |

With 1,600 predicates the integer filter plans in 2,634.3, 2,626.1 and 2,621.8 ms and the text filter in 3,055.4,
3,026.6 and 3,044.5 ms. On a release build the medians of the three differ by at most 2.0 % in every case, and their
ranges overlap. The 4 to 5 % that two `ci` profile wheels showed for the filters without a decimal does not show here,
before the screen or after it.

## Known differences that remain

- **ANSI off, a product past 38 digits** of two literals answered a `double` and now refuses, as `session.sql`
  does. Spark answers NULL.
- `corr` over two literals, such as `F.expr("corr(2.5, 1.5)")`, was refused with a broken schema error, as every aggregate over
  literals alone was. These aggregates now answer. With ANSI on `corr` answers NULL, as `session.sql` does, where Spark
  raises `DIVIDE_BY_ZERO`.
- `round` of a decimal keeps a wider scale, `nullif` keeps the common type, and `nvl` and `ifnull` answer
  `double`. The values are Spark's. `session.sql` answers the same.
- STRING arithmetic (`s + 0.1`), `double(1.25)` and the other type-name functions, `percentile` and `sign` still refuse.
- On the native door, one-argument `bround` of a decimal changes: `F.expr("bround(d)")` over `DECIMAL(10,2)` 2.50
  answered `decimal(10,2)` 0.02 and now answers `decimal(9,0)` 2, Spark's value.
- Twelve `F.expr` texts now give `session.sql`'s answer, which is not Spark's, in both modes: `NULL / <decimal literal>`
  for `-0.0`, `0.1`, `0.30`, `1.5` and `123456789012345678.5` (type `decimal`, Spark `double`; 5);
  `nullif(d, 123456789012345678.5)` and `nullif(e, …)` (`decimal(20,2)` and `decimal(24,6)`, Spark the column's type; 2);
  `pow(f, -0.0)`, `pow(g, -0.0)`, `pow(i, -0.0)` and `pow(l, -0.0)` (1.0 for a NULL base, Spark NULL; 4;
  [DATAFUSION-SIMPLIFIER-UPSTREAM-1](../../task/roadmap/mid-term/sweep-2026-11-16/datafusion-simplifier-upstream-1-card-2026-11-16.md),
  rewrite 5); `try_divide(NULL, 123456789012345678.5)` (raises `simplify_expressions` failed, Spark NULL; 1).
- `DELETE FROM t WHERE d LIKE '0.3%'` over a `DECIMAL(10,2)` column was refused (`type_coercion`) and now deletes the
  row. Spark 4.1.2 with Iceberg 1.11.0 fails on it with a `ClassCastException` (`connector.expressions.Cast` cannot be
  cast to `NamedReference`) in both modes and keeps the row.
- `nvl2(s, d, s)` answers `string`, on staging as now: RePark joins the first argument's type into the result, Spark
  does not.
- Text without columns and without a decimal is still analyzed as if ANSI were on
  ([FEXPR-LITERAL-ANSI-CONTEXT-1](../../task/roadmap/mid-term/cards-2026-11-30/fexpr-literal-ansi-context-1-card-2026-12-01.md)).
  Text that holds a decimal now follows the session.

## Measurement

Spark 4.1.2 with its default settings, `spark.sql.ansi.enabled` set to `true` and to `false`. One Parquet file holds the
six rows both engines read:

| id | d DECIMAL(10,2) | db DOUBLE | f FLOAT | i INT | l BIGINT | s STRING |
|---|---|---|---|---|---|---|
| 1 | 0.30 | 0.3 | 0.3 | 3 | 3 | '0.3' |
| 2 | 0.10 | 0.1 | 0.1 | 0 | 0 | '0.1' |
| 3 | 1.25 | 1.25 | 1.25 | 1 | 1 | '1.25' |
| 4 | -1.50 | -1.5 | -1.5 | -2 | -2 | '-1.5' |
| 5 | NULL | NULL | NULL | NULL | NULL | NULL |
| 6 | 0.00 | 0.30000000000000004 | 0.0 | 0 | 9007199254740993 | '0.30' |

"Before" is the CI wheel of `af4b486b4`. Each cell ran through `F.expr`, `withColumn`, `selectExpr`, `session.sql` and, for a
predicate, the three filter forms. Type, nullability and values were compared.

| Corpus | Answers compared | Left Spark's answer | Worse in value |
|---|---:|---:|---:|
| the tables below, 673 texts | 5,802 | 0 | 0 |
| every Spark function over decimal literals, 1,444 texts | 5,776 | 4 (`corr`, above) | 0 |
| every Spark function over a decimal literal beside each column, 980 texts | 3,920 | 0 | 0 |
| text, `VALUES`, unions, NULL, `LIKE`, casts, 144 texts | 1,140 | 0 | 0 |
| map lookups and `format_string`, 50 texts | 332 | 0 | 0 |

The same 3,252 texts through `F.expr` on a native frame, before against after: no answer changed. 154 aggregates over
literals alone, which refused with the broken schema error, now answer. The corpus holds no one-argument `bround` of a
decimal column, which does change on the native door (Known differences above).

`python/repark/tests/dataframe/test_fexpr_decimal_literal_1.py` pins 418 of these cells per ANSI mode against recorded Spark
answers, compares 576 generated expressions with `session.sql`, and compares native frames with `repark.sql()`.
`python/repark/tests/writes/test_fexpr_decimal_filter_write_1.py` pins the write, with a live Spark readback.

In the tables, `refused` means the engine raised. A column expression shows rows 1 to 4. `on:` and `off:` name the ANSI
mode where the two differ. Timestamps print in each engine's own session zone.

### Literals and literal arithmetic that moved

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `1.25` | `decimal(3,2)` 1.25 | `double` 1.25 | `decimal(3,2)` 1.25 |
| `0.1` | `decimal(1,1)` 0.1 | `double` 0.1 | `decimal(1,1)` 0.1 |
| `0.10` | `decimal(2,2)` 0.10 | `double` 0.1 | `decimal(2,2)` 0.10 |
| `.5` | `decimal(1,1)` 0.5 | `double` 0.5 | `decimal(1,1)` 0.5 |
| `5.` | `decimal(1,0)` 5 | `double` 5.0 | `decimal(1,0)` 5 |
| `0.0` | `decimal(1,1)` 0.0 | `double` 0.0 | `decimal(1,1)` 0.0 |
| `-0.0` | `decimal(1,1)` 0.0 | `double` -0.0 | `decimal(1,1)` 0.0 |
| `-1.25` | `decimal(3,2)` -1.25 | `double` -1.25 | `decimal(3,2)` -1.25 |
| `- 1.25` | `decimal(3,2)` -1.25 | `double` -1.25 | `decimal(3,2)` -1.25 |
| `+1.25` | `decimal(3,2)` 1.25 | `double` 1.25 | `decimal(3,2)` 1.25 |
| `-(1.25)` | `decimal(3,2)` -1.25 | `double` -1.25 | `decimal(3,2)` -1.25 |
| `00.10` | `decimal(2,2)` 0.10 | `double` 0.1 | `decimal(2,2)` 0.10 |
| `123456789.123456789` | `decimal(18,9)` 123456789.123456789 | `double` 123456789.12345679 | `decimal(18,9)` 123456789.123456789 |
| `18446744073709551616` | `decimal(20,0)` 18446744073709551616 | `double` 1.8446744073709552e+19 | `decimal(20,0)` 18446744073709551616 |
| `12345678901234567890123456789012345678` | `decimal(38,0)` 12345678901234567890123456789012345678 | `double` 1.2345678901234568e+37 | `decimal(38,0)` 12345678901234567890123456789012345678 |
| `123456789012345678901234567890123456789` | refused | `double` 1.2345678901234568e+38 | refused |
| `0.12345678901234567890123456789012345678` | `decimal(38,38)` 0.12345678901234567890123456789012345678 | `double` 0.12345678901234568 | `decimal(38,38)` 0.12345678901234567890123456789012345678 |
| `0.123456789012345678901234567890123456789` | refused | `double` 0.12345678901234568 | refused |
| `1234567890123456789.1234567890123456789` | `decimal(38,19)` 1234567890123456789.1234567890123456789 | `double` 1.2345678901234568e+18 | `decimal(38,19)` 1234567890123456789.1234567890123456789 |
| `0.1 + 0.2` | `decimal(2,1)` 0.3 | `double` 0.30000000000000004 | `decimal(2,1)` 0.3 |
| `0.1 - 0.2` | `decimal(2,1)` -0.1 | `double` -0.1 | `decimal(2,1)` -0.1 |
| `0.1 * 0.2` | `decimal(3,2)` 0.02 | `double` 0.020000000000000004 | `decimal(3,2)` 0.02 |
| `1.0 / 3` | `decimal(7,6)` 0.333333 | `double` 0.3333333333333333 | `decimal(7,6)` 0.333333 |
| `1 / 3.0` | `decimal(8,6)` 0.333333 | `double` 0.3333333333333333 | `decimal(8,6)` 0.333333 |
| `1.0 / 0` | on: refused; off: `decimal(7,6)` NULL | refused | on: refused; off: `decimal(7,6)` NULL |
| `1.0 / 0.0` | on: refused; off: `decimal(8,6)` NULL | refused | on: refused; off: `decimal(8,6)` NULL |
| `5.0 % 3` | `decimal(2,1)` 2.0 | `double` 2.0 | `decimal(2,1)` 2.0 |
| `5 % 0.3` | `decimal(1,1)` 0.2 | `double` 0.20000000000000018 | `decimal(1,1)` 0.2 |
| `5.5 % 0` | on: refused; off: `decimal(2,1)` NULL | refused | on: refused; off: `decimal(2,1)` NULL |
| `1.25 * 2` | `decimal(5,2)` 2.50 | `double` 2.5 | `decimal(5,2)` 2.50 |
| `2 * 1.25` | `decimal(5,2)` 2.50 | `double` 2.5 | `decimal(5,2)` 2.50 |
| `1 - 0.1` | `decimal(3,1)` 0.9 | `double` 0.9 | `decimal(3,1)` 0.9 |
| `1.5 + 5L` | `decimal(3,1)` 6.5 | `double` 6.5 | `decimal(3,1)` 6.5 |
| `0.1 + 0.2 = 0.3` | `boolean` True | `boolean` False | `boolean` True |
| `0.1 + 0.2 = 0.3D` | `boolean` True | `boolean` False | `boolean` True |
| `abs(-1.25)` | `decimal(3,2)` 1.25 | `double` 1.25 | `decimal(3,2)` 1.25 |
| `abs(1.25)` | `decimal(3,2)` 1.25 | `double` 1.25 | `decimal(3,2)` 1.25 |
| `round(1.255, 2)` | `decimal(4,2)` 1.26 | `double` 1.26 | `decimal(4,3)` 1.260 |
| `round(2.5)` | `decimal(2,0)` 3 | `double` 3.0 | `decimal(2,1)` 3.0 |
| `round(-2.5)` | `decimal(2,0)` -3 | `double` -3.0 | `decimal(2,1)` -3.0 |
| `round(125.5, -1)` | `decimal(4,0)` 130 | `double` 130.0 | `decimal(4,1)` 130.0 |
| `bround(2.5)` | `decimal(2,0)` 2 | `double` 2.0 | `decimal(2,0)` 2 |
| `ceil(1.25)` | `decimal(2,0)` 2 | `bigint` 2 | `decimal(2,0)` 2 |
| `floor(-1.25)` | `decimal(2,0)` -2 | `bigint` -2 | `decimal(2,0)` -2 |
| `nvl2(NULL, 1.5, 2)` | `decimal(11,1)` 2.0 | `double` 2.0 | `decimal(11,1)` 2.0 |
| `nullif(1.5, 1.50)` | `decimal(2,1)` NULL | `double` NULL | `decimal(3,2)` NULL |
| `nullif(1.5, 2D)` | `decimal(2,1)` 1.5 | `double` 1.5 | `decimal(2,1)` 1.5 |
| `coalesce(NULL, 1.5)` | `decimal(2,1)` 1.5 | `double` 1.5 | `decimal(2,1)` 1.5 |
| `coalesce(1.5, 2)` | `decimal(11,1)` 1.5 | `double` 1.5 | `decimal(11,1)` 1.5 |
| `coalesce(CAST(-0.0 AS DOUBLE), 0.0)` | `double` 0.0 | `double` -0.0 | `double` 0.0 |
| `CAST(coalesce(CAST(-0.0 AS DOUBLE), 0.0) AS DOUBLE)` | `double` 0.0 | `double` -0.0 | `double` 0.0 |
| `CAST(-0.0 AS DOUBLE)` | `double` 0.0 | `double` -0.0 | `double` 0.0 |
| `greatest(1.5, 2)` | `decimal(11,1)` 2.0 | `double` 2.0 | `decimal(11,1)` 2.0 |
| `greatest(1.5, 2.25)` | `decimal(3,2)` 2.25 | `double` 2.25 | `decimal(3,2)` 2.25 |
| `least(0.1, 0.2, 0.05)` | `decimal(2,2)` 0.05 | `double` 0.05 | `decimal(2,2)` 0.05 |
| `if(true, 0.5, 1)` | `decimal(11,1)` 0.5 | `double` 0.5 | `decimal(11,1)` 0.5 |
| `CASE WHEN true THEN 1.5 ELSE 2 END` | `decimal(11,1)` 1.5 | `double` 1.5 | `decimal(11,1)` 1.5 |
| `CASE WHEN 0.1 + 0.2 = 0.3 THEN 'yes' ELSE 'no' END` | `string` 'yes' | `string` 'no' | `string` 'yes' |
| `CASE 0.3 WHEN 0.1 + 0.2 THEN 1 ELSE 0 END` | `int` 1 | `int` 0 | `int` 1 |
| `CASE WHEN true THEN 1.5 END` | `decimal(2,1)` 1.5 | `double` 1.5 | `decimal(2,1)` 1.5 |
| `CAST(1.255 AS DECIMAL(10,2))` | `decimal(10,2)` 1.26 | `decimal(10,2)` 1.25 | `decimal(10,2)` 1.26 |
| `CAST(1.255D AS DECIMAL(10,2))` | `decimal(10,2)` 1.26 | `decimal(10,2)` 1.25 | `decimal(10,2)` 1.26 |
| `CAST(1.255e0 AS DECIMAL(10,2))` | `decimal(10,2)` 1.26 | `decimal(10,2)` 1.25 | `decimal(10,2)` 1.26 |
| `CAST(1.005D AS DECIMAL(10,2))` | `decimal(10,2)` 1.01 | `decimal(10,2)` 1.00 | `decimal(10,2)` 1.01 |
| `CAST(0.285D AS DECIMAL(3,2))` | `decimal(3,2)` 0.29 | `decimal(3,2)` 0.28 | `decimal(3,2)` 0.29 |
| `CAST(123.456 AS DECIMAL(4,2))` | on: refused; off: `decimal(4,2)` NULL | refused | on: refused; off: `decimal(4,2)` NULL |
| `CAST(3000000000.5 AS INT)` | on: refused; off: `int` -1294967296 | on: refused; off: `int` 2147483647 | on: refused; off: `int` -1294967296 |
| `CAST(1.50 AS STRING)` | `string` '1.50' | `string` '1.5' | `string` '1.50' |
| `CAST(0.1 + 0.2 AS DOUBLE)` | `double` 0.3 | `double` 0.30000000000000004 | `double` 0.3 |
| `typeof(1.25)` | `string` 'decimal(3,2)' | `string` 'double' | `string` 'decimal(3,2)' |
| `typeof(0.1 + 0.2)` | `string` 'decimal(2,1)' | `string` 'double' | `string` 'decimal(2,1)' |
| `typeof(1.0 / 3)` | `string` 'decimal(7,6)' | `string` 'double' | `string` 'decimal(7,6)' |
| `concat(1.50, 'a')` | `string` '1.50a' | `string` '1.5a' | `string` '1.50a' |
| `1.50 \|\| 'a'` | `string` '1.50a' | `string` '1.5a' | `string` '1.50a' |
| `array(1.5, 2)` | `array<decimal(11,1)>` [1.5, 2.0] | `array<double>` [1.5, 2.0] | `array<decimal(11,1)>` [1.5, 2.0] |
| `array(0.1, 0.25)` | `array<decimal(2,2)>` [0.10, 0.25] | `array<double>` [0.1, 0.25] | `array<decimal(2,2)>` [0.10, 0.25] |
| `map('a', 1.5)` | `map<string,decimal(2,1)>` {'a': 1.5} | `map<string,double>` {'a': 1.5} | `map<string,decimal(2,1)>` {'a': 1.5} |
| `map(1.5, 'a')` | `map<decimal(2,1),string>` {1.5: 'a'} | `map<double,string>` {1.5: 'a'} | `map<decimal(2,1),string>` {1.5: 'a'} |
| `named_struct('a', 1.25, 'b', 0.5)` | `struct<a:decimal(3,2),b:decimal(1,1)>` (1.25, 0.5) | `struct<a:double,b:double>` (1.25, 0.5) | `struct<a:decimal(3,2),b:decimal(1,1)>` (1.25, 0.5) |
| `struct(1.25 AS a)` | `struct<a:decimal(3,2)>` (1.25,) | `struct<a:double>` (1.25,) | `struct<a:decimal(3,2)>` (1.25,) |
| `sort_array(array(1.5, 0.25))` | `array<decimal(3,2)>` [0.25, 1.50] | `array<double>` [0.25, 1.5] | `array<decimal(3,2)>` [0.25, 1.50] |
| `array_max(array(1.5, 2.25))` | `decimal(3,2)` 2.25 | `double` 2.25 | `decimal(3,2)` 2.25 |
| `transform(array(1.5, 2.5), x -> x * 1.1)` | `array<decimal(5,2)>` [1.65, 2.75] | `array<double>` [1.6500000000000001, 2.75] | `array<decimal(5,2)>` [1.65, 2.75] |
| `transform(array(1, 2), x -> x + 0.5)` | `array<decimal(12,1)>` [1.5, 2.5] | `array<double>` [1.5, 2.5] | `array<decimal(12,1)>` [1.5, 2.5] |
| `filter(array(0.1, 0.3), x -> x = 0.1 + 0.2)` | `array<decimal(1,1)>` [0.3] | `array<double>` [] | `array<decimal(1,1)>` [0.3] |
| `aggregate(array(0.1, 0.2), 0.0, (a, x) -> a + x)` | refused | `double` 0.30000000000000004 | refused |
| `negative(1.5)` | `decimal(2,1)` -1.5 | `double` -1.5 | `decimal(2,1)` -1.5 |
| `mod(5.5, 2)` | `decimal(2,1)` 1.5 | `double` 1.5 | `decimal(2,1)` 1.5 |
| `pmod(-5.5, 2)` | `decimal(2,1)` 0.5 | `double` 0.5 | `decimal(2,1)` 0.5 |
| `try_add(1.5, 2.5)` | `decimal(3,1)` 4.0 | `double` 4.0 | `decimal(3,1)` 4.0 |
| `try_subtract(1.5, 2)` | `decimal(3,1)` -0.5 | `double` -0.5 | `decimal(3,1)` -0.5 |
| `try_multiply(1.5, 2.5)` | `decimal(5,2)` 3.75 | `double` 3.75 | `decimal(5,2)` 3.75 |
| `try_divide(1.0, 3)` | `decimal(7,6)` 0.333333 | `double` 0.3333333333333333 | `decimal(7,6)` 0.333333 |
| `try_divide(1.0, 0)` | `decimal(7,6)` NULL | `double` NULL | `decimal(7,6)` NULL |
| `hash(1.25)` | `int` 1910520950 | `int` 1919146617 | `int` 1910520950 |
| `xxhash64(1.25)` | `bigint` 2287599437899865974 | `bigint` -2298653122822136347 | `bigint` 2287599437899865974 |
| `elt(1, 1.5, 2.5)` | `string` '1.5' | `double` 1.5 | `decimal(2,1)` 1.5 |
| `length(1.50)` | `int` 4 | `int` 3 | `int` 4 |
| `NOT (0.1 + 0.2 = 0.3)` | `boolean` False | `boolean` True | `boolean` False |
| `99999999999999999999999999999999999999 + 0.1` | on: refused; off: `decimal(38,1)` NULL | `double` 1e+38 | on: refused; off: `decimal(38,1)` NULL |
| `99999999999999999999999999999999999999 * 10.0` | on: refused; off: `decimal(38,1)` NULL | `double` 1e+39 | refused |
| `12345678901234567890.123456789 * 12345678901234567890.123456789` | on: refused; off: `decimal(38,6)` NULL | `double` 1.5241578753238834e+38 | refused |
| `0.00000000000000000001 / 3` | `decimal(22,22)` 3.3E-21 | `double` 3.3333333333333333e-21 | `decimal(22,22)` 3.3E-21 |
| `(SELECT 0.1 + 0.2)` | `decimal(2,1)` 0.3 | `double` 0.30000000000000004 | `decimal(2,1)` 0.3 |
| `(SELECT max(v) FROM VALUES (1.5), (2.25) AS t(v))` | `decimal(3,2)` 2.25 | `double` 2.25 | `decimal(3,2)` 2.25 |
| `EXISTS (SELECT 1 WHERE 0.1 + 0.2 = 0.3)` | `boolean` True | `boolean` False | `boolean` True |

### Literals that already agreed and still do (104)

`1e2`, `1E2`, `1.5e-3`, `.5e1`, `-1e2`, `1.25BD`, `1e2BD`, `-1.5BD`, `1.25D`, `1.25F`, `-0.0D`, `1d`, `2f`, `5L`, `5S`, `5Y`, `-128Y`, `128Y`, `5`, `-5`, `2147483647`, `2147483648`, `-2147483648`, `-2147483649`, `9223372036854775807`, `9223372036854775808`, `-9223372036854775808`, `1.5 + 1D`, `1.5 + 1.5F`, `1.5 * 1e2`, `0.1D + 0.2D = 0.3`, `0.1 = 0.1D`, `0.1 = 0.1F`, `0.1 = '0.1'`, `0.10 = 0.1`, `1.0 = 1`, `0.1 < 0.2D`, `0.3 IN (0.1, 0.3)`, `0.3 IN (0.1D, 0.3D)`, `0.3D IN (0.1, 0.3)`, `1 IN (1.0, 2)`, `0.2 BETWEEN 0.1 AND 0.3`, `0.3D BETWEEN 0.1 AND 0.3`, `0.1 <=> 0.1D`, `round(1.255D, 2)`, `nvl(1.25, 2D)`, `coalesce(1.5, 2D)`, `coalesce(CAST(NULL AS DOUBLE), 0.0)`, `CAST(-0.0D AS DOUBLE)`, `CAST(0.0 AS DOUBLE)`, `greatest(1.5, 2D)`, `least(0.1, 0.05F)`, `if(false, 0.5, 1D)`, `CASE WHEN false THEN 1.5 ELSE 2D END`, `CAST(1.25 AS DECIMAL(3,2))`, `CAST(1.255F AS DECIMAL(10,2))`, `CAST(2.675D AS DECIMAL(10,2))`, `CAST(-1.255D AS DECIMAL(10,2))`, `TRY_CAST(1.255D AS DECIMAL(10,2))`, `CAST(1.25 AS DOUBLE)`, `CAST(0.1 AS FLOAT)`, `CAST(1.75 AS INT)`, `CAST(-1.75 AS INT)`, `CAST(300.5 AS TINYINT)`, `CAST(1.25 AS STRING)`, `CAST(1.50D AS STRING)`, `CAST(100.0 AS STRING)`, `CAST(0.0 AS BOOLEAN)`, `CAST('1.255' AS DECIMAL(10,2))`, `typeof(1e2)`, `format_number(1234.567, 2)`, `array(1.5, 2D)`, `array_contains(array(0.1, 0.2), 0.1)`, `array_contains(array(0.1D, 0.2D), 0.1)`, `to_json(named_struct('a', 1.25))`, `aggregate(array(0.1, 0.2), 0D, (a, x) -> a + x)`, `exists(array(0.3D), x -> x = 0.3)`, `sqrt(2.25)`, `pow(2.0, 0.5)`, `power(1.5, 2)`, `exp(1.5)`, `ln(2.5)`, `log(2.0, 8.0)`, `log10(100.0)`, `sin(0.5)`, `degrees(0.5)`, `signum(1.5)`, `hypot(3.0, 4.0)`, `isnan(1.5)`, `nanvl(1.5, 2.5)`, `bin(5)`, `make_interval(0, 0, 0, 0, 0, 0, 1.5)`, `make_dt_interval(0, 0, 0, 1.5)`, `make_timestamp(2020, 1, 1, 0, 0, 1.5)`, `width_bucket(5.3, 0.2, 10.6, 5)`, `substr('abcdef', 2, 3)`, `repeat('a', 2)`, `rand(1) < 1.5`, `0.1 > 0 AND 0.2 > 0`, `1`, `1 + 1`, `'0.1'`, `NULL`, `true`

### Literal expressions unlike Spark before and after

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `5.5 div 2` | `bigint` 2 | refused | refused |
| `1.5 + '2'` | `double` 3.5 | refused | refused |
| `1.5 * '2.5'` | `double` 3.75 | refused | refused |
| `ceil(1.255, 2)` | `decimal(4,2)` 1.26 | refused | refused |
| `floor(1.255, 2)` | `decimal(4,2)` 1.25 | refused | refused |
| `nvl(1.25, 2)` | `decimal(12,2)` 1.25 | `double` 1.25 | `double` 1.25 |
| `nvl(NULL, 1.5)` | `decimal(2,1)` 1.5 | `double` 1.5 | `double` 1.5 |
| `ifnull(NULL, 0.5)` | `decimal(1,1)` 0.5 | `double` 0.5 | `double` 0.5 |
| `CAST(123.456D AS DECIMAL(4,2))` | on: refused; off: `decimal(4,2)` NULL | refused | refused |
| `CAST(1.5 AS TIMESTAMP)` | `timestamp` datetime.datetime(1969, 12, 31, 19, 0, 1, 500000) | `timestamp` datetime.datetime(1970, 1, 1, 0, 0, 0, 1) | `timestamp` datetime.datetime(1970, 1, 1, 0, 0, 0, 1) |
| `double(1.25)` | `double` 1.25 | refused | refused |
| `float(1.25)` | `float` 1.25 | refused | refused |
| `decimal(1.75)` | `decimal(10,0)` 2 | refused | refused |
| `int(1.75)` | `int` 1 | refused | refused |
| `string(1.50)` | `string` '1.50' | refused | refused |
| `sign(-1.5)` | `double` -1.0 | refused | refused |
| `positive(1.5)` | `decimal(2,1)` 1.5 | refused | refused |
| `timestamp_seconds(1.5)` | `timestamp` datetime.datetime(1969, 12, 31, 19, 0, 1, 500000) | `timestamp` datetime.datetime(1970, 1, 1, 0, 0, 1, 500000) | `timestamp` datetime.datetime(1970, 1, 1, 0, 0, 1, 500000) |
| `timestamp_millis(1500)` | `timestamp` datetime.datetime(1969, 12, 31, 19, 0, 1, 500000) | `timestamp` datetime.datetime(1970, 1, 1, 0, 0, 1, 500000) | `timestamp` datetime.datetime(1970, 1, 1, 0, 0, 1, 500000) |
| `INTERVAL 1.5 SECONDS` | `interval second` datetime.timedelta(seconds=1, microseconds=500000) | refused | refused |
| `INTERVAL '1' DAY * 1.5` | `interval day to second` datetime.timedelta(days=1, seconds=43200) | refused | refused |
| `0.3 IN (SELECT 0.1 + 0.2)` | `boolean` True | refused | refused |
| `percentile_cont(0.5) WITHIN GROUP (ORDER BY 1.5)` | `double` 1.5 | refused | refused |

### Filters that moved: ids kept by `df.filter(F.expr(text))`

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `d = 0.1 + 0.2` | ids 1 | ids none | ids 1 |
| `0.1 + 0.2 = d` | ids 1 | ids none | ids 1 |
| `d != 0.1 + 0.2` | ids 2,3,4,6 | ids 1,2,3,4,6 | ids 2,3,4,6 |
| `d >= 0.1 + 0.2` | ids 1,3 | ids 3 | ids 1,3 |
| `d IN (0.1 + 0.2)` | ids 1 | ids none | ids 1 |
| `nvl(d, 0.3) = 0.1 + 0.2` | ids 1,5 | ids none | ids 1,5 |
| `CASE WHEN d = 0.1 + 0.2 THEN true ELSE false END` | ids 1 | ids none | ids 1 |
| `d IN (SELECT 0.1 + 0.2)` | ids 1 | ids none | ids 1 |
| `db = 0.1 + 0.2` | ids 1 | ids 6 | ids 1 |
| `0.1 + 0.2 = db` | ids 1 | ids 6 | ids 1 |
| `db != 0.1 + 0.2` | ids 2,3,4,6 | ids 1,2,3,4 | ids 2,3,4,6 |
| `db >= 0.1 + 0.2` | ids 1,3,6 | ids 3,6 | ids 1,3,6 |
| `db IN (0.1 + 0.2)` | ids 1 | ids 6 | ids 1 |
| `db BETWEEN 0.1 AND 0.1 + 0.2` | ids 1,2 | ids 1,2,6 | ids 1,2 |
| `nvl(db, 0.3) = 0.1 + 0.2` | ids 1,5 | ids 6 | ids 1,5 |
| `CASE WHEN db = 0.1 + 0.2 THEN true ELSE false END` | ids 1 | ids 6 | ids 1 |
| `db IN (SELECT 0.1 + 0.2)` | ids 1 | ids 6 | ids 1 |
| `nvl(f, 0.3) = 0.1 + 0.2` | ids 5 | ids none | ids 5 |
| `nvl(i, 0.3) = 0.1 + 0.2` | ids 5 | ids none | ids 5 |
| `nvl(l, 0.3) = 0.1 + 0.2` | ids 5 | ids none | ids 5 |
| `s = 0.1 + 0.2` | ids 1,6 | ids none | ids 1,6 |
| `0.1 + 0.2 = s` | ids 1,6 | ids none | ids 1,6 |
| `s != 0.1 + 0.2` | ids 2,3,4 | ids 1,2,3,4,6 | ids 2,3,4 |
| `s >= 0.1 + 0.2` | ids 1,3,6 | ids 3 | ids 1,3,6 |
| `s IN (0.3, 0.1)` | on: ids 1,2,6; off: ids 1,2 | ids 1,2,6 | on: ids 1,2,6; off: ids 1,2 |
| `s IN (0.1 + 0.2)` | on: ids 1,6; off: ids 1 | ids none | on: ids 1,6; off: ids 1 |
| `s NOT IN (0.3, 0.1)` | on: ids 3,4; off: ids 3,4,6 | ids 3,4 | on: ids 3,4; off: ids 3,4,6 |
| `nvl(s, 0.3) = 0.1 + 0.2` | ids 1,5,6 | ids none | ids 1,5,6 |
| `CASE WHEN s = 0.1 + 0.2 THEN true ELSE false END` | ids 1,6 | ids none | ids 1,6 |
| `s IN (SELECT 0.1 + 0.2)` | on: ids 1,6; off: ids 1 | ids none | on: ids 1,6; off: ids 1 |

The other 144 filters did not move. Three of them differ from Spark:

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `s + 0.1 = 0.4` | ids 1,6 | refused | refused |
| `s * 1.1 > 0.33` | ids 3 | refused | refused |
| `round(s, 1) = 0.3` | ids 1,6 | refused | refused |

### Column expressions that moved

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `d + 0.1` | `decimal(11,2)` 0.40, 0.20, 1.35, -1.40 | `double` 0.4, 0.2, 1.35, -1.4 | `decimal(11,2)` 0.40, 0.20, 1.35, -1.40 |
| `d - 0.1` | `decimal(11,2)` 0.20, 0.00, 1.15, -1.60 | `double` 0.19999999999999998, 0.0, 1.15, -1.6 | `decimal(11,2)` 0.20, 0.00, 1.15, -1.60 |
| `0.1 + d` | `decimal(11,2)` 0.40, 0.20, 1.35, -1.40 | `double` 0.4, 0.2, 1.35, -1.4 | `decimal(11,2)` 0.40, 0.20, 1.35, -1.40 |
| `d * 1.1` | `decimal(13,3)` 0.330, 0.110, 1.375, -1.650 | `double` 0.33, 0.11000000000000001, 1.375, -1.6500000000000001 | `decimal(13,3)` 0.330, 0.110, 1.375, -1.650 |
| `1.1 * d` | `decimal(13,3)` 0.330, 0.110, 1.375, -1.650 | `double` 0.33, 0.11000000000000001, 1.375, -1.6500000000000001 | `decimal(13,3)` 0.330, 0.110, 1.375, -1.650 |
| `d / 0.3` | `decimal(15,6)` 1.000000, 0.333333, 4.166667, -5.000000 | `double` 1.0, 0.33333333333333337, 4.166666666666667, -5.0 | `decimal(15,6)` 1.000000, 0.333333, 4.166667, -5.000000 |
| `1.0 / (d + 10)` | `decimal(16,13)` 0.0970873786408, 0.0990099009901, 0.0888888888889, 0.1176470588235 | `double` 0.0970873786407767, 0.09900990099009901, 0.08888888888888889, 0.11764705882352941 | `decimal(16,13)` 0.0970873786408, 0.0990099009901, 0.0888888888889, 0.1176470588235 |
| `d % 0.2` | `decimal(2,2)` 0.10, 0.10, 0.05, -0.10 | `double` 0.09999999999999998, 0.1, 0.04999999999999993, -0.09999999999999992 | `decimal(2,2)` 0.10, 0.10, 0.05, -0.10 |
| `d + 0.1 + 0.2` | `decimal(12,2)` 0.60, 0.40, 1.55, -1.20 | `double` 0.6000000000000001, 0.4, 1.55, -1.2 | `decimal(12,2)` 0.60, 0.40, 1.55, -1.20 |
| `-d + 0.5` | `decimal(11,2)` 0.20, 0.40, -0.75, 2.00 | `double` 0.2, 0.4, -0.75, 2.0 | `decimal(11,2)` 0.20, 0.40, -0.75, 2.00 |
| `coalesce(d, 0.0)` | `decimal(10,2)` 0.30, 0.10, 1.25, -1.50 | `double` 0.3, 0.1, 1.25, -1.5 | `decimal(10,2)` 0.30, 0.10, 1.25, -1.50 |
| `coalesce(d, 0.125)` | `decimal(11,3)` 0.300, 0.100, 1.250, -1.500 | `double` 0.3, 0.1, 1.25, -1.5 | `decimal(11,3)` 0.300, 0.100, 1.250, -1.500 |
| `greatest(d, 0.25)` | `decimal(10,2)` 0.30, 0.25, 1.25, 0.25 | `double` 0.3, 0.25, 1.25, 0.25 | `decimal(10,2)` 0.30, 0.25, 1.25, 0.25 |
| `least(d, 0.25, 1)` | `decimal(12,2)` 0.25, 0.10, 0.25, -1.50 | `double` 0.25, 0.1, 0.25, -1.5 | `decimal(12,2)` 0.25, 0.10, 0.25, -1.50 |
| `if(d IS NULL, 0.5, d)` | `decimal(10,2)` 0.30, 0.10, 1.25, -1.50 | `double` 0.3, 0.1, 1.25, -1.5 | `decimal(10,2)` 0.30, 0.10, 1.25, -1.50 |
| `CASE WHEN d > 0.25 THEN 1.5 ELSE d END` | `decimal(10,2)` 1.50, 0.10, 1.50, -1.50 | `double` 1.5, 0.1, 1.5, -1.5 | `decimal(10,2)` 1.50, 0.10, 1.50, -1.50 |
| `CASE WHEN d > 0.25 THEN 1.5 ELSE 0 END` | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 | `double` 1.5, 0.0, 1.5, 0.0 | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 |
| `round(d * 1.5, 1)` | `decimal(12,1)` 0.5, 0.2, 1.9, -2.3 | `double` 0.4, 0.2, 1.9, -2.3 | `decimal(13,3)` 0.500, 0.200, 1.900, -2.300 |
| `CAST(d * 1.5 AS DECIMAL(10,1))` | `decimal(10,1)` 0.5, 0.2, 1.9, -2.3 | `decimal(10,1)` 0.4, 0.2, 1.9, -2.3 | `decimal(10,1)` 0.5, 0.2, 1.9, -2.3 |
| `array(d, 0.5)` | `array<decimal(10,2)>` [0.30, 0.50], [0.10, 0.50], [1.25, 0.50], [-1.50, 0.50] | `array<double>` [0.3, 0.5], [0.1, 0.5], [1.25, 0.5], [-1.5, 0.5] | `array<decimal(10,2)>` [0.30, 0.50], [0.10, 0.50], [1.25, 0.50], [-1.50, 0.50] |
| `named_struct('a', d, 'b', 0.5)` | `struct<a:decimal(10,2),b:decimal(1,1)>` (0.30, 0.5), (0.10, 0.5), (1.25, 0.5), (-1.50, 0.5) | `struct<a:decimal(10,2),b:double>` (0.30, 0.5), (0.10, 0.5), (1.25, 0.5), (-1.50, 0.5) | `struct<a:decimal(10,2),b:decimal(1,1)>` (0.30, 0.5), (0.10, 0.5), (1.25, 0.5), (-1.50, 0.5) |
| `pow(d, 2.0)` | `double` 0.09, 0.010000000000000002, 1.5625, 2.25 | `decimal(10,2)` 0.09, 0.01, 1.56, 2.25 | `double` 0.09, 0.010000000000000002, 1.5625, 2.25 |
| `CASE WHEN db > 0.25 THEN 1.5 ELSE 0 END` | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 | `double` 1.5, 0.0, 1.5, 0.0 | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 |
| `named_struct('a', db, 'b', 0.5)` | `struct<a:double,b:decimal(1,1)>` (0.3, 0.5), (0.1, 0.5), (1.25, 0.5), (-1.5, 0.5) | `struct<a:double,b:double>` (0.3, 0.5), (0.1, 0.5), (1.25, 0.5), (-1.5, 0.5) | `struct<a:double,b:decimal(1,1)>` (0.3, 0.5), (0.1, 0.5), (1.25, 0.5), (-1.5, 0.5) |
| `f + 0.1BD` | `double` 0.40000001192092893, 0.20000000149011612, 1.35, -1.4 | `float` 0.4000000059604645, 0.20000000298023224, 1.350000023841858, -1.399999976158142 | `double` 0.40000001192092893, 0.20000000149011612, 1.35, -1.4 |
| `nullif(f, 0.3)` | `float` 0.30000001192092896, 0.10000000149011612, 1.25, -1.5 | `double` 0.30000001192092896, 0.10000000149011612, 1.25, -1.5 | `float` 0.30000001192092896, 0.10000000149011612, 1.25, -1.5 |
| `CASE WHEN f > 0.25 THEN 1.5 ELSE 0 END` | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 | `double` 1.5, 0.0, 1.5, 0.0 | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 |
| `named_struct('a', f, 'b', 0.5)` | `struct<a:float,b:decimal(1,1)>` (0.30000001192092896, 0.5), (0.10000000149011612, 0.5), (1.25, 0.5), (-1.5, 0.5) | `struct<a:float,b:double>` (0.30000001192092896, 0.5), (0.10000000149011612, 0.5), (1.25, 0.5), (-1.5, 0.5) | `struct<a:float,b:decimal(1,1)>` (0.30000001192092896, 0.5), (0.10000000149011612, 0.5), (1.25, 0.5), (-1.5, 0.5) |
| `i + 0.1` | `decimal(12,1)` 3.1, 0.1, 1.1, -1.9 | `double` 3.1, 0.1, 1.1, -1.9 | `decimal(12,1)` 3.1, 0.1, 1.1, -1.9 |
| `i - 0.1` | `decimal(12,1)` 2.9, -0.1, 0.9, -2.1 | `double` 2.9, -0.1, 0.9, -2.1 | `decimal(12,1)` 2.9, -0.1, 0.9, -2.1 |
| `0.1 + i` | `decimal(12,1)` 3.1, 0.1, 1.1, -1.9 | `double` 3.1, 0.1, 1.1, -1.9 | `decimal(12,1)` 3.1, 0.1, 1.1, -1.9 |
| `i * 1.1` | `decimal(13,1)` 3.3, 0.0, 1.1, -2.2 | `double` 3.3000000000000003, 0.0, 1.1, -2.2 | `decimal(13,1)` 3.3, 0.0, 1.1, -2.2 |
| `1.1 * i` | `decimal(13,1)` 3.3, 0.0, 1.1, -2.2 | `double` 3.3000000000000003, 0.0, 1.1, -2.2 | `decimal(13,1)` 3.3, 0.0, 1.1, -2.2 |
| `i / 0.3` | `decimal(17,6)` 10.000000, 0.000000, 3.333333, -6.666667 | `double` 10.0, 0.0, 3.3333333333333335, -6.666666666666667 | `decimal(17,6)` 10.000000, 0.000000, 3.333333, -6.666667 |
| `1.0 / (i + 10)` | `decimal(13,12)` 0.076923076923, 0.100000000000, 0.090909090909, 0.125000000000 | `double` 0.07692307692307693, 0.1, 0.09090909090909091, 0.125 | `decimal(13,12)` 0.076923076923, 0.100000000000, 0.090909090909, 0.125000000000 |
| `i % 0.2` | `decimal(1,1)` 0.0, 0.0, 0.0, 0.0 | `double` 0.19999999999999984, 0.0, 0.19999999999999996, -0.1999999999999999 | `decimal(1,1)` 0.0, 0.0, 0.0, 0.0 |
| `i + 0.1 + 0.2` | `decimal(13,1)` 3.3, 0.3, 1.3, -1.7 | `double` 3.3000000000000003, 0.30000000000000004, 1.3, -1.7 | `decimal(13,1)` 3.3, 0.3, 1.3, -1.7 |
| `-i + 0.5` | `decimal(12,1)` -2.5, 0.5, -0.5, 2.5 | `double` -2.5, 0.5, -0.5, 2.5 | `decimal(12,1)` -2.5, 0.5, -0.5, 2.5 |
| `coalesce(i, 0.0)` | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 |
| `coalesce(i, 0.125)` | `decimal(13,3)` 3.000, 0.000, 1.000, -2.000 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(13,3)` 3.000, 0.000, 1.000, -2.000 |
| `greatest(i, 0.25)` | `decimal(12,2)` 3.00, 0.25, 1.00, 0.25 | `double` 3.0, 0.25, 1.0, 0.25 | `decimal(12,2)` 3.00, 0.25, 1.00, 0.25 |
| `least(i, 0.25, 1)` | `decimal(12,2)` 0.25, 0.00, 0.25, -2.00 | `double` 0.25, 0.0, 0.25, -2.0 | `decimal(12,2)` 0.25, 0.00, 0.25, -2.00 |
| `if(i IS NULL, 0.5, i)` | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 |
| `nullif(i, 0.3)` | `int` 3, 0, 1, -2 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 |
| `CASE WHEN i > 0.25 THEN 1.5 ELSE i END` | `decimal(11,1)` 1.5, 0.0, 1.5, -2.0 | `double` 1.5, 0.0, 1.5, -2.0 | `decimal(11,1)` 1.5, 0.0, 1.5, -2.0 |
| `CASE WHEN i > 0.25 THEN 1.5 ELSE 0 END` | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 | `double` 1.5, 0.0, 1.5, 0.0 | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 |
| `round(i * 1.5, 1)` | `decimal(14,1)` 4.5, 0.0, 1.5, -3.0 | `double` 4.5, 0.0, 1.5, -3.0 | `decimal(13,1)` 4.5, 0.0, 1.5, -3.0 |
| `array(i, 0.5)` | `array<decimal(11,1)>` [3.0, 0.5], [0.0, 0.5], [1.0, 0.5], [-2.0, 0.5] | `array<double>` [3.0, 0.5], [0.0, 0.5], [1.0, 0.5], [-2.0, 0.5] | `array<decimal(11,1)>` [3.0, 0.5], [0.0, 0.5], [1.0, 0.5], [-2.0, 0.5] |
| `named_struct('a', i, 'b', 0.5)` | `struct<a:int,b:decimal(1,1)>` (3, 0.5), (0, 0.5), (1, 0.5), (-2, 0.5) | `struct<a:int,b:double>` (3, 0.5), (0, 0.5), (1, 0.5), (-2, 0.5) | `struct<a:int,b:decimal(1,1)>` (3, 0.5), (0, 0.5), (1, 0.5), (-2, 0.5) |
| `l + 0.1` | `decimal(22,1)` 3.1, 0.1, 1.1, -1.9 | `double` 3.1, 0.1, 1.1, -1.9 | `decimal(22,1)` 3.1, 0.1, 1.1, -1.9 |
| `l - 0.1` | `decimal(22,1)` 2.9, -0.1, 0.9, -2.1 | `double` 2.9, -0.1, 0.9, -2.1 | `decimal(22,1)` 2.9, -0.1, 0.9, -2.1 |
| `0.1 + l` | `decimal(22,1)` 3.1, 0.1, 1.1, -1.9 | `double` 3.1, 0.1, 1.1, -1.9 | `decimal(22,1)` 3.1, 0.1, 1.1, -1.9 |
| `l * 1.1` | `decimal(23,1)` 3.3, 0.0, 1.1, -2.2 | `double` 3.3000000000000003, 0.0, 1.1, -2.2 | `decimal(23,1)` 3.3, 0.0, 1.1, -2.2 |
| `1.1 * l` | `decimal(23,1)` 3.3, 0.0, 1.1, -2.2 | `double` 3.3000000000000003, 0.0, 1.1, -2.2 | `decimal(23,1)` 3.3, 0.0, 1.1, -2.2 |
| `l / 0.3` | `decimal(27,6)` 10.000000, 0.000000, 3.333333, -6.666667 | `double` 10.0, 0.0, 3.3333333333333335, -6.666666666666667 | `decimal(27,6)` 10.000000, 0.000000, 3.333333, -6.666667 |
| `1.0 / (l + 10)` | `decimal(23,22)` 0.0769230769230769230769, 0.1000000000000000000000, 0.0909090909090909090909, 0.1250000000000000000000 | `double` 0.07692307692307693, 0.1, 0.09090909090909091, 0.125 | `decimal(23,22)` 0.0769230769230769230769, 0.1000000000000000000000, 0.0909090909090909090909, 0.1250000000000000000000 |
| `l % 0.2` | `decimal(1,1)` 0.0, 0.0, 0.0, 0.0 | `double` 0.19999999999999984, 0.0, 0.19999999999999996, -0.1999999999999999 | `decimal(1,1)` 0.0, 0.0, 0.0, 0.0 |
| `l + 0.1 + 0.2` | `decimal(23,1)` 3.3, 0.3, 1.3, -1.7 | `double` 3.3000000000000003, 0.30000000000000004, 1.3, -1.7 | `decimal(23,1)` 3.3, 0.3, 1.3, -1.7 |
| `-l + 0.5` | `decimal(22,1)` -2.5, 0.5, -0.5, 2.5 | `double` -2.5, 0.5, -0.5, 2.5 | `decimal(22,1)` -2.5, 0.5, -0.5, 2.5 |
| `coalesce(l, 0.0)` | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 |
| `coalesce(l, 0.125)` | `decimal(23,3)` 3.000, 0.000, 1.000, -2.000 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(23,3)` 3.000, 0.000, 1.000, -2.000 |
| `greatest(l, 0.25)` | `decimal(22,2)` 3.00, 0.25, 1.00, 0.25 | `double` 3.0, 0.25, 1.0, 0.25 | `decimal(22,2)` 3.00, 0.25, 1.00, 0.25 |
| `least(l, 0.25, 1)` | `decimal(22,2)` 0.25, 0.00, 0.25, -2.00 | `double` 0.25, 0.0, 0.25, -2.0 | `decimal(22,2)` 0.25, 0.00, 0.25, -2.00 |
| `if(l IS NULL, 0.5, l)` | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 |
| `nullif(l, 0.3)` | `bigint` 3, 0, 1, -2 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 |
| `CASE WHEN l > 0.25 THEN 1.5 ELSE l END` | `decimal(21,1)` 1.5, 0.0, 1.5, -2.0 | `double` 1.5, 0.0, 1.5, -2.0 | `decimal(21,1)` 1.5, 0.0, 1.5, -2.0 |
| `CASE WHEN l > 0.25 THEN 1.5 ELSE 0 END` | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 | `double` 1.5, 0.0, 1.5, 0.0 | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 |
| `round(l * 1.5, 1)` | `decimal(24,1)` 4.5, 0.0, 1.5, -3.0 | `double` 4.5, 0.0, 1.5, -3.0 | `decimal(23,1)` 4.5, 0.0, 1.5, -3.0 |
| `CAST(l * 1.5 AS DECIMAL(10,1))` | on: refused; off: `decimal(10,1)` 4.5, 0.0, 1.5, -3.0 | refused | on: refused; off: `decimal(10,1)` 4.5, 0.0, 1.5, -3.0 |
| `array(l, 0.5)` | `array<decimal(21,1)>` [3.0, 0.5], [0.0, 0.5], [1.0, 0.5], [-2.0, 0.5] | `array<double>` [3.0, 0.5], [0.0, 0.5], [1.0, 0.5], [-2.0, 0.5] | `array<decimal(21,1)>` [3.0, 0.5], [0.0, 0.5], [1.0, 0.5], [-2.0, 0.5] |
| `named_struct('a', l, 'b', 0.5)` | `struct<a:bigint,b:decimal(1,1)>` (3, 0.5), (0, 0.5), (1, 0.5), (-2, 0.5) | `struct<a:bigint,b:double>` (3, 0.5), (0, 0.5), (1, 0.5), (-2, 0.5) | `struct<a:bigint,b:decimal(1,1)>` (3, 0.5), (0, 0.5), (1, 0.5), (-2, 0.5) |
| `coalesce(s, 0.0)` | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' | `double` 0.3, 0.1, 1.25, -1.5 | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' |
| `coalesce(s, 0.125)` | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' | `double` 0.3, 0.1, 1.25, -1.5 | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' |
| `greatest(s, 0.25)` | refused | `double` 0.3, 0.25, 1.25, 0.25 | refused |
| `least(s, 0.25, 1)` | refused | `double` 0.25, 0.1, 0.25, -1.5 | `decimal(12,2)` 0.25, 0.10, 0.25, -1.50 |
| `if(s IS NULL, 0.5, s)` | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' | `double` 0.3, 0.1, 1.25, -1.5 | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' |
| `nullif(s, 0.3)` | `string` NULL, '0.1', '1.25', '-1.5' | `double` NULL, 0.1, 1.25, -1.5 | `string` NULL, '0.1', '1.25', '-1.5' |
| `CASE WHEN s > 0.25 THEN 1.5 ELSE s END` | on: `double` 1.5, 0.1, 1.5, -1.5; off: `string` '1.5', '0.1', '1.5', '-1.5' | `double` 1.5, 0.1, 1.5, -1.5 | on: `double` 1.5, 0.1, 1.5, -1.5; off: `string` '1.5', '0.1', '1.5', '-1.5' |
| `CASE WHEN s > 0.25 THEN 1.5 ELSE 0 END` | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 | `double` 1.5, 0.0, 1.5, 0.0 | `decimal(11,1)` 1.5, 0.0, 1.5, 0.0 |
| `array(s, 0.5)` | on: `array<double>` [0.3, 0.5], [0.1, 0.5], [1.25, 0.5], [-1.5, 0.5]; off: `array<string>` ['0.3', '0.5'], ['0.1', '0.5'], ['1.25', '0.5'], ['-1.5', '0.5'] | `array<double>` [0.3, 0.5], [0.1, 0.5], [1.25, 0.5], [-1.5, 0.5] | on: `array<double>` [0.3, 0.5], [0.1, 0.5], [1.25, 0.5], [-1.5, 0.5]; off: `array<string>` ['0.3', '0.5'], ['0.1', '0.5'], ['1.25', '0.5'], ['-1.5', '0.5'] |
| `named_struct('a', s, 'b', 0.5)` | `struct<a:string,b:decimal(1,1)>` ('0.3', 0.5), ('0.1', 0.5), ('1.25', 0.5), ('-1.5', 0.5) | `struct<a:string,b:double>` ('0.3', 0.5), ('0.1', 0.5), ('1.25', 0.5), ('-1.5', 0.5) | `struct<a:string,b:decimal(1,1)>` ('0.3', 0.5), ('0.1', 0.5), ('1.25', 0.5), ('-1.5', 0.5) |
| `sum(d * 1.1) OVER (ORDER BY id)` | `decimal(23,3)` 0.330, 0.440, 1.815, 0.165 | `double` 0.33, 0.44000000000000006, 1.815, 0.1649999999999998 | `decimal(23,3)` 0.330, 0.440, 1.815, 0.165 |
| `sum(0.1) OVER (ORDER BY id)` | `decimal(11,1)` 0.1, 0.2, 0.3, 0.4 | `double` 0.1, 0.2, 0.30000000000000004, 0.4 | `decimal(11,1)` 0.1, 0.2, 0.3, 0.4 |
| `transform(array(d, 0.5), x -> x * 1.1)` | `array<decimal(13,3)>` [0.330, 0.550], [0.110, 0.550], [1.375, 0.550], [-1.650, 0.550] | `array<double>` [0.33, 0.55], [0.11000000000000001, 0.55], [1.375, 0.55], [-1.6500000000000001, 0.55] | `array<decimal(13,3)>` [0.330, 0.550], [0.110, 0.550], [1.375, 0.550], [-1.650, 0.550] |
| `concat(s, 1.50)` | `string` '0.31.50', '0.11.50', '1.251.50', '-1.51.50' | `string` '0.31.5', '0.11.5', '1.251.5', '-1.51.5' | `string` '0.31.50', '0.11.50', '1.251.50', '-1.51.50' |
| ``d` = 0.1 + 0.2` | `boolean` True, False, False, False | `boolean` False, False, False, False | `boolean` True, False, False, False |
| `t.d = 0.1 + 0.2` | `boolean` True, False, False, False | `boolean` False, False, False, False | `boolean` True, False, False, False |
| `D = 0.1 + 0.2` | `boolean` True, False, False, False | `boolean` False, False, False, False | `boolean` True, False, False, False |

### Column expressions still unlike Spark

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `nvl(d, 1.5)` | `decimal(10,2)` 0.30, 0.10, 1.25, -1.50 | `double` 0.3, 0.1, 1.25, -1.5 | `double` 0.3, 0.1, 1.25, -1.5 |
| `round(d * 1.5, 1)` | `decimal(12,1)` 0.5, 0.2, 1.9, -2.3 | `double` 0.4, 0.2, 1.9, -2.3 | `decimal(13,3)` 0.500, 0.200, 1.900, -2.300 |
| `1.0 / (f + 10)` | on: `double` 0.09708737852841051, 0.09900990097549146, 0.08888888888888889, 0.11764705882352941; off: `double` 0.09708737684291771, 0.0990098972505665, 0.08888888888888889, 0.11764705882352941 | `double` 0.09708737684291771, 0.0990098972505665, 0.08888888888888889, 0.11764705882352941 | `double` 0.09708737684291771, 0.0990098972505665, 0.08888888888888889, 0.11764705882352941 |
| `f * 2` | on: `double` 0.6000000238418579, 0.20000000298023224, 2.5, -3.0; off: `float` 0.6000000238418579, 0.20000000298023224, 2.5, -3.0 | `float` 0.6000000238418579, 0.20000000298023224, 2.5, -3.0 | `float` 0.6000000238418579, 0.20000000298023224, 2.5, -3.0 |
| `nvl(i, 1.5)` | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 |
| `nullif(i, 0.3)` | `int` 3, 0, 1, -2 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(11,1)` 3.0, 0.0, 1.0, -2.0 |
| `round(i * 1.5, 1)` | `decimal(14,1)` 4.5, 0.0, 1.5, -3.0 | `double` 4.5, 0.0, 1.5, -3.0 | `decimal(13,1)` 4.5, 0.0, 1.5, -3.0 |
| `nvl(l, 1.5)` | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 | `double` 3.0, 0.0, 1.0, -2.0 |
| `nullif(l, 0.3)` | `bigint` 3, 0, 1, -2 | `double` 3.0, 0.0, 1.0, -2.0 | `decimal(21,1)` 3.0, 0.0, 1.0, -2.0 |
| `round(l * 1.5, 1)` | `decimal(24,1)` 4.5, 0.0, 1.5, -3.0 | `double` 4.5, 0.0, 1.5, -3.0 | `decimal(23,1)` 4.5, 0.0, 1.5, -3.0 |
| `s + 0.1` | `double` 0.4, 0.2, 1.35, -1.4 | refused | refused |
| `s - 0.1` | `double` 0.19999999999999998, 0.0, 1.15, -1.6 | refused | refused |
| `0.1 + s` | `double` 0.4, 0.2, 1.35, -1.4 | refused | refused |
| `s * 1.1` | `double` 0.33, 0.11000000000000001, 1.375, -1.6500000000000001 | refused | refused |
| `1.1 * s` | `double` 0.33, 0.11000000000000001, 1.375, -1.6500000000000001 | refused | refused |
| `s / 0.3` | `double` 1.0, 0.33333333333333337, 4.166666666666667, -5.0 | refused | refused |
| `1.0 / (s + 10)` | on: refused; off: `double` 0.0970873786407767, 0.09900990099009901, 0.08888888888888889, 0.11764705882352941 | refused | refused |
| `s % 0.2` | `double` 0.09999999999999998, 0.1, 0.04999999999999993, -0.09999999999999992 | refused | refused |
| `s + 0.1 + 0.2` | `double` 0.6000000000000001, 0.4, 1.55, -1.2 | refused | refused |
| `s * 2` | on: refused; off: `double` 0.6, 0.2, 2.5, -3.0 | refused | refused |
| `s + 1e-1` | `double` 0.4, 0.2, 1.35, -1.4 | refused | refused |
| `s + 0.1D` | `double` 0.4, 0.2, 1.35, -1.4 | refused | refused |
| `s + 0.1BD` | `double` 0.4, 0.2, 1.35, -1.4 | refused | refused |
| `-s + 0.5` | `double` 0.2, 0.4, -0.75, 2.0 | refused | refused |
| `nvl(s, 1.5)` | on: `double` 0.3, 0.1, 1.25, -1.5; off: `string` '0.3', '0.1', '1.25', '-1.5' | `string` '0.3', '0.1', '1.25', '-1.5' | `string` '0.3', '0.1', '1.25', '-1.5' |
| `least(s, 0.25, 1)` | refused | `double` 0.25, 0.1, 0.25, -1.5 | `decimal(12,2)` 0.25, 0.10, 0.25, -1.50 |
| `round(s * 1.5, 1)` | `double` 0.4, 0.2, 1.9, -2.3 | refused | refused |
| `CAST(s * 1.5 AS DECIMAL(10,1))` | `decimal(10,1)` 0.4, 0.2, 1.9, -2.3 | refused | refused |
| `pow(s, 2.0)` | `double` 0.09, 0.010000000000000002, 1.5625, 2.25 | refused | refused |

### Aggregates that moved

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `sum(d * 1.1)` | `decimal(23,3)` 0.165 | `double` 0.16500000000000004 | `decimal(23,3)` 0.165 |
| `sum(d + 0.1)` | `decimal(21,2)` 0.65 | `double` 0.6500000000000001 | `decimal(21,2)` 0.65 |
| `avg(d + 0.5)` | `decimal(15,6)` 0.530000 | `double` 0.53 | `decimal(15,6)` 0.530000 |
| `max(coalesce(d, 0.5))` | `decimal(10,2)` 1.25 | `double` 1.25 | `decimal(10,2)` 1.25 |
| `count_if(d >= 0.1 + 0.2)` | `bigint` 2 | `bigint` 1 | `bigint` 2 |
| `sum(CASE WHEN d = 0.1 + 0.2 THEN 1 ELSE 0 END)` | `bigint` 1 | `bigint` 0 | `bigint` 1 |
| `sum(d) + 0.5` | `decimal(21,2)` 0.65 | `double` 0.65 | `decimal(21,2)` 0.65 |
| `collect_list(d + 0.1)` | `array<decimal(11,2)>` [0.40, 0.20, 1.35, -1.40, 0.10] | `array<double>` [0.4, 0.2, 1.35, -1.4, 0.1] | `array<decimal(11,2)>` [0.40, 0.20, 1.35, -1.40, 0.10] |
| `count_if(db >= 0.1 + 0.2)` | `bigint` 3 | `bigint` 2 | `bigint` 3 |
| `sum(db) FILTER (WHERE db > 0.1 + 0.2)` | `double` 1.55 | `double` 1.25 | `double` 1.55 |
| `sum(i * 1.1)` | `decimal(23,1)` 2.2 | `double` 2.2 | `decimal(23,1)` 2.2 |
| `sum(i + 0.1)` | `decimal(22,1)` 2.5 | `double` 2.5000000000000004 | `decimal(22,1)` 2.5 |
| `avg(i + 0.5)` | `decimal(16,5)` 0.90000 | `double` 0.9 | `decimal(16,5)` 0.90000 |
| `max(coalesce(i, 0.5))` | `decimal(11,1)` 3.0 | `double` 3.0 | `decimal(11,1)` 3.0 |
| `sum(i) + 0.5` | `decimal(22,1)` 2.5 | `double` 2.5 | `decimal(22,1)` 2.5 |
| `collect_list(i + 0.1)` | `array<decimal(12,1)>` [3.1, 0.1, 1.1, -1.9, 0.1] | `array<double>` [3.1, 0.1, 1.1, -1.9, 0.1] | `array<decimal(12,1)>` [3.1, 0.1, 1.1, -1.9, 0.1] |
| `sum(l * 1.1)` | `decimal(33,1)` 9907919180215094.5 | `double` 9907919180215094.0 | `decimal(33,1)` 9907919180215094.5 |
| `sum(l + 0.1)` | `decimal(32,1)` 9007199254740995.5 | `double` 9007199254740994.0 | `decimal(32,1)` 9007199254740995.5 |
| `avg(l + 0.5)` | `decimal(26,5)` 1801439850948199.50000 | `double` 1801439850948199.2 | `decimal(26,5)` 1801439850948199.50000 |
| `max(coalesce(l, 0.5))` | `decimal(21,1)` 9007199254740993.0 | `double` 9007199254740992.0 | `decimal(21,1)` 9007199254740993.0 |
| `sum(l) + 0.5` | `decimal(22,1)` 9007199254740995.5 | `double` 9007199254740996.0 | `decimal(22,1)` 9007199254740995.5 |
| `collect_list(l + 0.1)` | `array<decimal(22,1)>` [3.1, 0.1, 1.1, -1.9, 9007199254740993.1] | `array<double>` [3.1, 0.1, 1.1, -1.9, 9007199254740992.0] | `array<decimal(22,1)>` [3.1, 0.1, 1.1, -1.9, 9007199254740993.1] |
| `max(coalesce(s, 0.5))` | on: `double` 1.25; off: `string` '1.25' | `double` 1.25 | on: `double` 1.25; off: `string` '1.25' |
| `count_if(s >= 0.1 + 0.2)` | `bigint` 3 | `bigint` 1 | `bigint` 3 |
| `sum(CASE WHEN s = 0.1 + 0.2 THEN 1 ELSE 0 END)` | `bigint` 2 | `bigint` 0 | `bigint` 2 |
| `sum(0.1)` | `decimal(11,1)` 0.6 | refused | `decimal(11,1)` 0.6 |
| `sum(1.25)` | `decimal(13,2)` 7.50 | refused | `decimal(13,2)` 7.50 |
| `avg(0.1)` | `decimal(5,5)` 0.10000 | refused | `decimal(5,5)` 0.10000 |
| `count(0.5)` | `bigint` 6 | refused | `bigint` 6 |
| `max(1.5)` | `decimal(2,1)` 1.5 | refused | `decimal(2,1)` 1.5 |
| `sum(1.5D)` | `double` 9.0 | refused | `double` 9.0 |

### Aggregates still unlike Spark

| Text | Spark 4.1.2 | RePark before | RePark after |
|---|---|---|---|
| `min(nvl(d, -0.5))` | `decimal(10,2)` -1.50 | `double` -1.5 | `double` -1.5 |
| `percentile(d, 0.5)` | `double` 0.1 | refused | refused |
| `sum(db * 1.1)` | `double` 0.4949999999999999 | `double` 0.4950000000000001 | `double` 0.4950000000000001 |
| `sum(db + 0.1)` | `double` 0.9500000000000003 | `double` 0.9500000000000001 | `double` 0.9500000000000001 |
| `avg(db + 0.5)` | `double` 0.5900000000000001 | `double` 0.59 | `double` 0.59 |
| `sum(db) + 0.5` | `double` 0.95 | `double` 0.9500000000000002 | `double` 0.9500000000000002 |
| `percentile(db, 0.5)` | `double` 0.3 | refused | refused |
| `sum(f + 0.1)` | `double` 0.6500000134110452 | `double` 0.6500000134110455 | `double` 0.6500000134110455 |
| `percentile(f, 0.5)` | `double` 0.10000000149011612 | refused | refused |
| `min(nvl(i, -0.5))` | `decimal(11,1)` -2.0 | `double` -2.0 | `double` -2.0 |
| `percentile(i, 0.5)` | `double` 0.0 | refused | refused |
| `min(nvl(l, -0.5))` | `decimal(21,1)` -2.0 | `double` -2.0 | `double` -2.0 |
| `percentile(l, 0.5)` | `double` 1.0 | refused | refused |
| `sum(s * 1.1)` | `double` 0.49499999999999983 | refused | refused |
| `sum(s + 0.1)` | `double` 0.9500000000000003 | refused | refused |
| `avg(s + 0.5)` | `double` 0.5900000000000001 | refused | refused |
| `min(nvl(s, -0.5))` | on: `double` -1.5; off: `string` '-0.5' | `string` '-0.5' | `string` '-0.5' |
| `sum(s) + 0.5` | `double` 0.95 | refused | refused |
| `sum(s) FILTER (WHERE s > 0.1 + 0.2)` | `double` 1.25 | refused | refused |
| `percentile_approx(s, 0.5)` | `double` 0.3 | refused | refused |
| `percentile(s, 0.5)` | `double` 0.3 | refused | refused |
| `collect_list(s + 0.1)` | `array<double>` [0.4, 0.2, 1.35, -1.4, 0.4] | refused | refused |
| `first(0.5)` | `decimal(1,1)` 0.5 | refused | refused |
