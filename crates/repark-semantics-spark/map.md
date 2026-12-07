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
