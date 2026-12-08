# repark-plan-spec: the unresolved plan every front end produces

**Ring 1 (contracts) of RePark's own engine.** Status: first code, engine unit F3, on F0's skeleton.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

A statement as the user wrote it, as a tree: names are name parts, nothing has been looked up, and every node
knows where in the source it came from. It is the only plan that holds a column name. A SQL parser and a
DataFrame call build the same tree for the same request.

## What it owns

- **Statements.** A query, each row-change statement (every `INSERT` form, `DELETE`, `UPDATE`, `MERGE` with all
  its clauses), and the DDL and commands RePark supports.
- **Relations.** A named table or function with its name parts and options; inline values; projection; filter;
  join with its kind and its `ON` or `USING`; aggregation with its grouping kind; sort; limit and offset; set
  operations; window definitions; sampling; pivot and unpivot; generators; a named subquery; common table
  expressions; hints; time travel.
- **Expressions.** A name as written; a star with its qualifier; a function call with its name parts, arguments,
  named arguments, `DISTINCT`, `FILTER` and null treatment; a typed literal; a cast to a written type; an alias;
  `CASE`; a lambda and its variables; a window expression; scalar, `IN` and `EXISTS` subqueries; a parameter
  marker; field and element access.
- **A span on every node,** from `repark-error`: the place in the statement text, or the DataFrame call site.
- **Builders** for front ends, the stable printed form, and the reader that loads that form back.

## What must always hold

1. **Nothing is resolved.** No node holds a column id, a looked-up table, a resolved function, or a type the
   user did not write. The only types present are the ones in the text: casts, DDL columns, typed literals.
2. **Every node has a span.** A node without one cannot be constructed.
3. **No front end shows through.** The tree holds no SQL text to be parsed later and no reference to a parser.
   Two front ends that mean the same thing produce equal trees.
4. **The printed form is stable and complete.** Every tree prints, the print is the same on every run, and
   reading the print back gives an equal tree. Golden files and the parser's round-trip test rest on this.
5. **Room for all of Spark Connect.** Every relation and expression kind of Spark Connect that carries a
   query or a row change has a place here, so the server door of a later stage needs no change to this
   crate's shape. A kind left out (plugin hooks, the ML relation, the commands that register functions,
   stream or act on the session) is listed in this file's notes with the stage that adds it. No opaque
   catch-all kind stands in for one, because that would be the catch-all arm rule 9 forbids.
6. **The tree is closed.** Its enums are not `non_exhaustive`, and no code matches them with a catch-all arm
   (rule 9): a new node kind fails to compile until every pass has decided what to do with it.
7. **Few may depend on it.** Only front ends (ring 2), the analysis ring (ring 3) and the test kit depend on
   this crate (rule 1). Nothing after the analyzer can see a name.
8. **It holds no behaviour** (rule 4): types, builders, the printer, the reader, and structural checks only.
9. **Depth is bounded once, for every stage** (unit T2). A tree nests at most as deep as the engine's plan
   nesting limit (`repark-error`). Up to that limit a tree is built, printed, read back, compared, cloned and
   dropped from a thread with an ordinary 2 MiB stack. Every tree the parser accepts is inside the limit, so
   the engine never prints a plan it then refuses to read.

## What it may depend on

`repark-types` (written types and typed literals) and `repark-error` (spans). No outside crate today. The
printed form is the engine's own text format, so unit F3 needs no serialization library; if one is wanted later,
it is asked of the owner by name. Since unit T1 the format's writer and reader are `repark-error`'s and the forms
of types and values are `repark-types`'s, shared with the logical plan; this crate holds the forms of its own
nodes only.

## What it must not contain

- Name resolution, type inference, defaults that a dialect decides, or any rewrite.
- A node that exists for one optimization or one execution strategy.
- Anything that says how Spark SQL spells a construct. Spelling is the parser's.

## Exit tests

- **F3:** print and read back give an equal tree, for trees built to cover every node kind. Every relation and
  expression kind of Spark Connect is listed against the node that holds it. A node cannot be built without a
  span.

## Ideas this follows

Spark Connect's relations and expressions; Flink's planner-neutral operation tree; Sail's plan spec (read as a
reference, not copied).

## Notes for the next unit

Not contract text. Unit F3, 2026-12-07; step 0 measured Spark 4.1.2's parser over the 132,873 texts of the P0
corpus it accepts (328 node classes, each with a place) and read Spark Connect's message files (127 kinds;
every relation and expression kind is held except `ml_relation` and the plugin hooks `extension` and `unknown`).

**Files.** `src/lib.rs` (public names), `macros.rs` (the four macros that declare every node and generate its
printer, reader and walk), `origin.rs`, `name.rs`, `written.rs` (`WrittenType`), `expr.rs`, `relation.rs`,
`statement.rs`, `ddl.rs` (the statement families' enums), `clause.rs` (clause items, properties, partition values),
`walk.rs` (`Walk`, `Visit`; an explicit stack since T3), (no `deep.rs` since T3b: the `Deep` trait and the
`deep_*` macros are `repark-error`'s), `check.rs` (structural checks), `build.rs` (builders), `text.rs` (since T1: the
re-exports of `repark_error::text`, the origin's form, the plan id, `MAX_PLAN_DEPTH`). Tests: `src/text/tests.rs`
with the generator in `src/text/tests/generate.rs`, `src/written/tests.rs`,
`src/check/tests.rs`; `tests/golden/` holds 70 corpus statements (facade and scoreboard texts only) built with the
builders, each printed into `tests/golden/plans/NN-name.txt` (the text, a blank line, the plan). `PLAN_SPEC_BLESS=1`
rewrites them.

**Node kinds.** A node is a `Statement`, `Relation` or `Expr` (an origin and a kind) or a clause item; each has a
required `origin` and no `Default`. Everything else is a field.

| Family | Kinds |
|---|---|
| `StatementKind` (36) | Query, With, Insert, MultiInsert, Delete, Update, Merge, CreateTable, CreateView, CreateNamespace, CreateFunction, CreateVariable, Drop, AlterTable (26 actions, the Iceberg ones among them), AlterView (5), AlterNamespace (4), Describe (4 targets), Show (11), Use, SetConfig, Reset, SetVariable, Cache, Uncache, ClearCache, IsCached, ObjectExists, Refresh, Analyze, Truncate, Repair, Call, Explain, ExecuteImmediate, Write, Parameterized |
| `RelationKind` (48) | Table, Source, Values, OneRow, Range, Cached, Function, Project, Filter, Join, AsOfJoin, Aggregate, Pivot, Unpivot, Sort, Limit, Offset, Tail, SetOperation, Distinct, Alias, With, WindowDefinitions, Sample, Generate, Hint, Repartition, WithColumns, RenameColumns, DropColumns, ToColumns, ToSchema, Statistic, NaFunction, ShowText, Observe, ParseData, Transpose, Parameterized, Command, MapPartitions, GroupMap, CoGroupMap, ApplyWithState, InlineTableFunction, InlineDataSource, WithWatermark, PipeOperator |
| `ExprKind` (30) | Column, Regex, Star, Literal, Parameter, Unary (12 ops), Binary (20 ops), InList, InSubquery, Exists, ScalarSubquery, Like, LikeMulti, Cast, Call, NamedArgument, Alias, Case, Lambda, LambdaVariable, Window, Extract, UpdateField, GroupingSet, TableArgument, Collate, SemiStructured, InlineFunction, PipeExpression, PipeOrdinal |
| Clause items (6) | SortItem, Assignment, MergeClause, ColumnDef, Cte, NamedWindow |

**Decisions, with the reason for each.**

- A name is `Name::Parts`, the parts as written, unquoted, case kept, with no quoting flag: Spark keeps only the
  parts, its resolver ignores quoting, and its errors re-quote every part. `IDENTIFIER(expr)` is `Name::Computed`.
- Operators are `Unary` and `Binary` with closed op enums: Spark's parser builds them as expressions no function
  can shadow, and the coercion tables are keyed by operator. `!=` is `Not(Eq)` and `IS DISTINCT FROM` is
  `Not(NullSafeEq)`, as Spark builds them. Special syntax Spark builds as a builtin (`TRIM(BOTH ..)`,
  `SUBSTRING(.. FROM ..)`, `POSITION`, `OVERLAY`, `TIMESTAMPADD`, `FIRST(x IGNORE NULLS)`, `||`, a row
  constructor) is a `Call` with `scope: Builtin` and the SQL function's argument order; `BETWEEN` is a `Call`
  to `between`, and `count(*)` is `count(1)`, as Spark's parser writes them.
- `Origin::Text(Span)` is a span of the statement text; `Origin::Call(CallSite)` is a DataFrame call (Spark
  Connect's `PythonOrigin`). The origin's kind is also the fact that tells the analyzer which front end built a
  node, for the one naming rule that differs (DataFrame names look through a chain of casts).
- Settings a statement carries: `SetConfig`, `Reset`; hints are `Relation::Hint`; relation options and table
  properties are `Property { key, value: Option<Expr> }` (string values as string literals, so `0010` keeps its
  text; `OPTIONS` values stay expressions, as Spark 4 keeps them). Parser settings are not in the tree.
- A construct beyond Spark is a variant of an `Extension*` enum: `WrittenType::Extension(ExtensionType)` for
  `TIMESTAMP_NS` and `TIMESTAMPTZ_NS`, nestable through `WrittenType::array`, `map` and `structure`, which keep a
  type with no extension inside as `WrittenType::Spark`, so every type has one form.
- Literals are `repark_types::Scalar` (the parser converts `DATE '..'` with the session zone, as Spark does). Their
  equality is `Scalar::equals_exact`, which ignores Iceberg field ids in a literal's type; the print keeps them.
- Simple `CASE x WHEN v` is a searched `Case` over `x = v`; a frame bound is a signed `Value`; an ordinal, `ALL`
  and `DEFAULT` stay a literal or a name for the analyzer; a view's or SQL function's text is cut from the
  statement text by its query's span; one `Limit` stands for Spark's `GlobalLimit(LocalLimit)`.
- DataFrame-only operators are their own relations, because they expand against the input's schema. A function
  in another language is `InlineFunction` with its `FunctionCode` (Python, Scala, Java) and opaque `Payload`; how
  RePark runs one is the UDF runtime's question, not this crate's.
- Names Spark's parser makes up stay out: an `AS v(a, b)` list stays on the `Alias` (Spark moves it into the
  inline table), `colN` for unnamed `VALUES` columns and a view's default schema binding are the analyzer's.
- Outside this unit: SQL scripting (P5), `TRANSFORM` and Hive storage clauses (P5),
  Connect's plugin hooks and `ml_relation`, and the Connect commands that register functions, drive streaming or
  act on the session (stage S7, S8).

**Added by unit P3** (queries): `GroupingSet.given` (`GROUP BY a, b GROUPING SETS (..)` keeps `a, b`, which
changes the grouping columns), `Cte.max_level` (`MAX RECURSION LEVEL n`), `Star.replace` (pipe `|> SET`),
`ExprKind::PipeExpression` (Spark's marker on each pipe `SELECT`, `EXTEND`, `SET`, `AGGREGATE` item),
`ExprKind::PipeOrdinal` (a pipe `AGGREGATE` ordinal) and `RelationKind::PipeOperator` (the boundary under a pipe
`WHERE`). **By unit P4** (row changes): `InsertTarget::Table { table }` is a table relation, with the span and
`WITH (..)` options Spark's builder gives it; `StatementKind::With` holds the CTEs before a row change (Spark's
`UnresolvedWith` over it). **P5:** `ColumnChange::Redefine` (Hive `CHANGE COLUMN`). Each re-pinned the print digest.

**The printed form.** A node prints as `(Kind ORIGIN [#PLAN_ID] :field VALUE ...)`, every field named, in
declaration order. `ORIGIN` is `@START-STOP/LINE:COLUMN` (character offsets, the stop inclusive) or `@call
"function" "site"`. A value is: `true`/`false`; an integer; a float in Rust's shortest form or `nan:BITS`; a
string in double quotes (`\\ \" \n \t \r \u{HEX}`); `-` for none; `[v ...]` for a list; a name as `["a" "b"]` or
`(Identifier EXPR)`; a unit variant as its bare name, another as `(Variant :field VALUE ...)`. A type is `int`,
`string`, `(decimal 10 2)`, `(array T NULLABLE)`, `(map K V NULLABLE)`, `(struct (field "n" T NULLABLE
[:metadata [...]] [:id N]) ...)` and so on, or `timestamp_ns`/`timestamp_tz_ns`. A literal is `(int 1)`,
`(decimal P S UNSCALED)`, `(date DAYS)`, a bare string or boolean, `(null T)` and so on. A group that does not fit
in 100 characters puts each field on its own line, two columns per level of nesting, at most 64 (unit T4:
[the layout](../repark-error/src/text/map.md)). The reader takes any spacing, refuses a node with no origin, an
unknown kind or field, a field out of order, text after the tree, and a spelling the writer does not write.

**The reader's bound (unit T1).** Before T1 the reader was private, recursive and unbounded, and one debug
frame of a kind's reader held the fields of every variant: a 2 MiB debug stack read 39 nested expressions and
16 nested relations or statements before it overflowed (a crash, not an error); an error named a token's index.
Now each variant reads in its own function (`macros.rs`: a table of non-capturing closures, `text::ReadFn`), which
measured 476, 289 and 271 levels, and every node form states `MAX_PLAN_DEPTH`, 128 groups of `(` and `[`, about
half the worst. A deeper text is refused before any node is read, with the line and column of the first group
past the bound. Since T2 `MAX_PLAN_DEPTH` is `repark_error::stack::PLAN_NESTING_LIMIT`, 4,096 groups. `read_value` and
`print_value` run a deep text or tree on a stack sized for it, so every tree the parser can build (1,899 groups
at most, `repark-parser-spark`'s `parse/tests/plans.rs`) and every tree up to the limit reads back from a 2 MiB
thread. Each node's `write` returns at once when the writer is cut (`Writer::is_cut`), so a first print on the
caller's stack stops after 64 groups. Since T3 no node derives `Clone`, `PartialEq` or `Debug`: `repark-error`'s `Deep` and
`deep_*` macros (shared since T3b) give each a depth-carrying form that moves to a fresh stack after 128 node levels
([repark-error's stack notes](../repark-error/src/stack/map.md)), and `Walk` is an explicit stack (`step`). `Debug`
prints byte for byte as the derive did (`debug_prints_as_the_derive_did`; its digest moved with the `CHAR` literal text, types fix round 2). `Drop` fits more than 16,384 levels. The forms of types and values are `repark-types`' (explicit stacks); this crate keeps its nodes',
the origin's (`Span`'s form is `repark-error`'s), `WrittenType`'s and `Payload`'s.

**Tests that hold the shape.** `generated_trees_round_trip` (21,000 trees, every kind and variant, depth 4, print
digest pinned), `one_changed_value_makes_an_unequal_tree`, `reader_refuses_a_node_without_origin`,
`each_kind_prints_its_own_tag`, `corpus_statements_print_as_their_golden_files`; since T1
`a_tree_at_the_bound_reads_back_on_a_small_stack` and `hostile_tree_texts_never_panic`; since T2 the three tests of
`src/text/tests/limit.rs` (an expression chain, a relation chain and a statement nesting both, at the limit and one past;
since T3 built, cloned, compared, `Debug`-printed and walked there with no wrapper), `debug_prints_as_the_derive_did`
and `generated_trees_clone_and_compare`; since T4 `a_wide_projection_prints_in_linear_size` and a token digest
(spacing outside strings squeezed) beside the print digest, unchanged when T4 re-pinned it. A golden span is the text of the
construct; the parser units may move spans to their grammar rules and re-bless. Spark 4.1.2 parsed the 70 texts
in step 0 and its trees have the same operator shapes (Iceberg statements and the extension type aside, which its
plain parser refuses).
