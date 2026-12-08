# repark-semantics-spark: Spark's rules, as measured tables in one place

**Ring 3 (analysis) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit A1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

Everything that makes the analyzer answer as Spark 4.1.2 answers, written as tables: where a name is looked up
first, which type an operator gives for each pair of types, which casts exist and what each may do, what may be
stored into what, what a result column is called, and which error is reported when two apply. When someone asks
"what does Spark do here", the answer is a row in this crate.

## What it owns

- **The name lookup order** for each clause, the seven binding rules measured on 2026-12-06 among them.
- **The coercion table:** for an operator or a function parameter and the types offered, the conversion Spark
  applies or the error it raises, with ANSI on and with ANSI off.
- **The cast table:** for each pair of types, whether a cast exists, whether Spark applies it implicitly, and
  what it does on a value that does not fit, in each mode.
- **Store assignment:** what may be written into a column of each type, and how.
- **Output column names:** the name Spark gives a result column for each shape of expression.
- **Error precedence:** which condition Spark reports when a statement is wrong in more than one way, and the
  suggestion list of a "column not found" error.
- **The implementation of the analyzer's rule interfaces** over these tables.

## What must always hold

1. **Every row is measured.** A row states what Spark 4.1.2 does, was measured on Spark (by analysis alone, with
   no query run, wherever that is enough), and the measurement can be repeated with the test kit's recorder. A
   row nobody measured does not merge. Reading Spark's source says where to look; it does not replace measuring.
2. **Both modes.** Where ANSI on and off differ, both are rows.
3. **Tables are total.** For every pair of types there is an answer: a conversion, or the error condition. No
   pair falls through to a default.
4. **Rules, not machinery.** There is no scope handling, no tree walking and no id here. The analyzer owns
   those; this crate answers its questions.
5. **Spark is the only authority.** DataFusion's coercion, another engine's rule, or what seems reasonable is
   not a source for a row. Where RePark deliberately differs from Spark, the row says so and points at the
   recorded divergence.
6. **A table is data a reviewer can read.** A rule is a row, not a branch buried in a function, wherever the
   rule is regular enough to be one.

## What it may depend on

`repark-analyzer` (a declared same-ring edge: this crate implements the rule interfaces the analyzer defines),
`repark-plan-spec` (a result column's name is derived from the expression as written), `repark-function-api`,
`repark-types`, `repark-conf` and `repark-error`. The test kit as a `dev` dependency. No outside crate today.

## What it must not contain

- A rule for a dialect other than Spark's. That is another `repark-semantics-*` crate.
- Function implementations or kernels. This crate says which conversion applies; it does not perform it.
- A DataFusion type (rule 6).

## Exit tests

- **A1:** the name lookup rows that the single-table cells of the binding grid need; output names equal Spark's
  on a measured grid.
- **A2 (merge class: verifier):** the result type of every operator and cast for every pair of types, with ANSI
  on and off, and how function arguments are converted: a grid of several thousand cells measured on Spark by
  analysis alone, with 0 cells off.
- **A5:** the precedence rows, measured on a grid of statements that are wrong in two ways.
- **A6 (merge class: verifier):** the store assignment rows the row-change cells need.

Each stage's first step measures on Spark and reads the same piece in Spark's source and in Sail, as the
owner's rule of 2026-12-05 requires. Reading is all it does; nothing is ported.

## Ideas this follows

Spark 4.1.2 as measured; PostgreSQL's cast table, where 249 rows with a context each define every conversion.

## Notes for the next unit

Not contract text. Unit A1, 2026-12-07. The grid is `tests/fixtures/binding.requests.txt` and
`binding.answers.txt`: 3,140 cells of Spark 4.1.2 with Iceberg 1.11.0, recorded by the recorder's `binding`
kind (analysis alone: each projected item and filter with every column as its ordinal in the one relation
read, and each extraction as a step). `b.*` (2,890): a table `ice.ns.t` with columns named like the table,
an alias, the namespace and the catalog, read ten ways (no alias; aliased `q`, `a`, `k`, `st`, `t`; a
temporary view `t` with and without an alias; an alias list; `USE ice.ns` then `t`), 132 spellings in the
`SELECT` list and 25 in `WHERE`, under both `spark.sql.caseSensitive` settings. `n.*` (210): output names of
105 written items. `g.*` (16): the SELECT forms of the 337-cell grid's eight top-level cells. `x.*` (24):
lateral aliases, literal functions, metadata columns, extraction refusals, filters, a duplicate alias name.

**The rule table** (`names.rs`, each row with the cells that justify it; the tests check every cited cell):

| Row | Spark | Cells |
|---|---|---|
| Order | `Qualified(3)`, `(2)`, `(1)`, `Bare`, then the same four over hidden columns | b.ci.0037, 0007, 0005, 0137; x.ci.0006, 0005 |
| Qualifier match | the written parts are the last parts of the qualifier | b.ci.0007, 0085, 0097; b.cs.0085; g.ci.9291 |
| A failed step | refuses (R4) | x.ci.0004, b.ci.0012 |
| Qualifiers | unaliased table: catalog, namespace, name; temporary view: its name; aliased (also an alias list): the alias only (R6) | b.ci.0037, 0181, 0137, 0797, 0799, 0973; g.ci.9294 |
| Steps | struct by name or text key: field; array of structs by name: every element's field; array: item; map: value (a dotted name is a key); other: `INVALID_EXTRACT_BASE_FIELD_TYPE` | b.ci.0003, 0008, 0009; n.ci.0016, 0014; x.ci.0003 |
| Star | a relation's qualifier first, then a struct column | b.ci.0654, 0126, 0124, 0132 |
| Literal functions | `current_date`, `current_timestamp`, `current_time`, `current_user`, `user`, `session_user`, `grouping__id` when no column binds | x.ci.0002 |
| Lateral aliases | an earlier item's name when no column binds | x.ci.0001 |
| Identifiers | `caseSensitive=false`: Java's `equalsIgnoreCase`, character by character; `true`: exact | every `b.cs` cell |
| Operators | the registry name each operator calls (`+`, `=`, `negative`, `isnotnull`...) | F5a's `registry.tsv` |

**Output names** (`output.rs`, `OUTPUT_CELLS`): an alias; a column as written (`withName`); a path by its last
written part; a star by the declared names; an element as `input[key]` and a field by key as `input.key`, a
path inside them printed in full (`st.y.z` for `st.y['z']`); an integer, decimal, string, null, boolean,
date, binary or interval literal as Spark's pretty form. Calls and operators, casts, float, double and
timestamp literals need a printing rule a later unit adds (measured: `(k + 1)`, `upper(s)`, `(k IN (1, 2))`,
`k` for `CAST(k AS STRING)`, `1.0E10`).

**Measured results.** Grid (`b`, `x`): 2,914 cells, 855 bound equal, 2,051 refused with Spark's condition, 8
reported not supported yet (a lateral alias, a literal function, a metadata column, a non-boolean filter, each
under both settings), 0 off. Output names (`n`): 79 equal (73 named, 6 refused with Spark's condition), 131
reported for a later unit. The 337 cells: 8 bound in full, 329 with the outer statement bound and the
subquery reported for A4, none bound differently.

**The corpus** (`tests/grid/corpus.rs`, ignored; `REPARK_ANALYZER_CORPUS` names a file of the P0 corpus's
70,201 accepted query texts, one per line, escaped): counted by what stops each, and its single-relation
projection items by output-name class. The corpus records no catalog, so a statement that reads a table stops
at the table's description; its count is the in-reach upper bound, not a bound count.
