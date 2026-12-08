# repark-function-api: what a function declares

**Ring 1 (contracts) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit F5.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

The declaration of a function: its identity, the types it takes and returns, how it treats nulls, whether it is
deterministic, whether it can fail, and whether it may be folded. The analyzer reads these to bind a call; the
executor of a later stage reads the same declarations to run it. There is one table, not two.

The crate has two halves. The declaring half is built in unit F5. The calling half (how a function is run on
vectors, and an aggregate's create, add, merge, serialize and finish) comes with execution in stage S4 and is
not part of this contract yet.

## What it owns

- **The function id.** A stable identity for a function, which a plan can carry and another machine can look up.
- **The kind:** scalar, aggregate, window, or generator.
- **The type rule.** From argument types and the evaluation mode, either the argument conversions to apply and
  the result type with its nullability, or the error condition Spark raises for those arguments. Data where the
  rule is regular; a pure function over types where it is not.
- **The evaluation mode.** The settings a function's meaning depends on (ANSI above all), captured as a small
  value when a call is bound, so the bound call no longer reads settings.
- **The properties:** null handling, determinism, whether evaluation can raise and under which mode, whether a
  call with constant arguments may be folded.
- **Named and optional arguments** as part of the declaration.
- **The lookup.** A trait by which the analyzer finds the candidates for a name, built-in or registered in the
  session.

## What must always hold

1. **One declaration, two readers.** The analyzer and the executor read the same table. A function is never
   described a second time somewhere else.
2. **A type rule is total and pure.** The same argument types and mode always give the same answer, and every
   combination gives either a result or a named error condition.
3. **Declarations are data.** An id and a resolved signature serialize, so a physical plan names a function by
   id (rule 8).
4. **"Can fail" is always declared,** per evaluation mode. A rewrite may not move, merge or drop a call that can
   fail (rule 3), so a missing answer here is not allowed to mean "cannot fail".
5. **A bound call carries its mode.** After analysis, how a call behaves does not depend on a setting read later.
6. **Small traits** (rule 4): no trait here has more than ten methods; a trait that grows is split by role.
7. **No evaluation and no batches** in the declaring half, and never a DataFusion type (rule 6).

## What it may depend on

`repark-types` and `repark-error`. No outside crate today. The calling half will depend on the batch crate when
it exists; that edge is declared then.

## What it must not contain

- The functions themselves. A function's declaration lives with its family; this crate holds the shape of a
  declaration and the lookup.
- Coercion tables. How Spark converts an argument to fit a parameter is a table in `repark-semantics-spark`;
  a type rule asks for a conversion and the analyzer applies the dialect's table.
- Session state. The lookup is a trait; what is registered lives with the session.

## Exit tests

- **F5:** every trait is under the method limit. An in-memory implementation of the lookup passes the test kit's
  suite for it: a built-in, an overloaded name, a named argument, an unknown name, a wrong argument count, each
  with the error condition Spark gives. A declaration serializes and loads back equal.

## Ideas this follows

DuckDB and ClickHouse, where null and constant handling is applied once by the framework; PostgreSQL's function
flags that the planner reads; RisingWave's single signature table read by both the binder and the executor.
