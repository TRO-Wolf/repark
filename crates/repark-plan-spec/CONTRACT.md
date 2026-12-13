# Contract: repark-plan-spec

The navigation map of this crate is [map.md](map.md).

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
