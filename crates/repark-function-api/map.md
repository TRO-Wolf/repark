# repark-function-api: what a function declares

**Ring 1 (contracts) of RePark's own engine.** Status: the declaring half, engine unit F5a, on F0's skeleton
(unit F5 of the build plan is built as two: F5a here, F5b in `repark-connector-api`).
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

The declaration of a function: its identity, the types it takes and returns, how it treats nulls, whether it is
deterministic, whether it can fail, and whether it may be folded. The analyzer reads these to bind a call; the
executor of a later stage reads the same declarations to run it. There is one table, not two.

The crate has two halves. The declaring half is built in unit F5a. The calling half (how a function is run on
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
- **The properties:** null handling; determinism in three classes (the same answer for the same arguments; one
  answer for the whole query, as `current_timestamp` gives; free to vary by row); whether evaluation can raise
  and under which mode; whether a call with constant arguments may be folded.
- **The resolved signature.** What a bound call stores in a plan: the function id, the argument types after
  conversion, the result type with its nullability, and the mode.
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
8. **No input can crash it, and errors are the engine's.** A type rule, the lookup and the reader of the text
   form refuse a hostile input (a deep type, a long argument list, a damaged text) with a `repark_error::Error`
   and never panic. Where Spark has a condition for the refusal, it is Spark's.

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

- **F5a:** every trait is under the method limit. The lookup's suite lives in the test kit, so that every later
  implementation is run through the same cases, and the test kit's in-memory implementation passes it: a
  built-in, an overloaded name, a named argument, an unknown name, a wrong argument count, each with the error
  condition Spark gives. A function id, a mode and a resolved signature serialize and load back equal; a type
  rule written as a function is named by its function's id and is not serialized by value. The shape holds
  every built-in of Spark 4.1.2's registry, and a measured sample of declarations gives Spark's result type,
  nullability and conversions.

## Ideas this follows

DuckDB and ClickHouse, where null and constant handling is applied once by the framework; PostgreSQL's function
flags that the planner reads; RisingWave's single signature table read by both the binder and the executor.

## Files

| Path | Holds |
|---|---|
| `src/id.rs` | `FunctionId`, `Origin`, the id's display. |
| `src/mode.rs` | `Mode`, `Setting`, `Facet`, `TimestampKind`. |
| `src/expect.rs` | `Expect`: Spark's abstract parameter types, membership and printed name. |
| `src/rule.rs`, `src/rule/data.rs` | `TypeRule` (data or a named function), `Coercion`, `Site`, `Argument`, `Bound`, `Refusal`, the data form. |
| `src/declaration.rs` | `Declaration`, `Kind` and its shapes, `Signature`, `Parameter`, `Properties`, `Failure`, `Determinism`; `bind`. |
| `src/signature.rs` | `ResolvedSignature` and its checks. |
| `src/lookup.rs`, `src/lookup/named.rs` | `FunctionLookup` and Spark's name, count and named-argument resolution. |
| `src/stored.rs`, `src/stored/tests.rs` | Unit F4: the stored form of `Origin`, `FunctionId`, `Setting`, `Mode`, `Column`, `Output` and `ResolvedSignature` on `repark_error::text`, and the `Deep` leaf impls of the id, the mode and the signature. |
| `tests/cells/`, `tests/fixtures/` | The registry (529 rows), the sample (6,540 cells), the cast nullability (146), the failures (114). Type texts in the cells are read with the Spark parser's reader (`support.rs::read_type`, a test-only edge to `repark-parser-spark`, unit P2b). |

## Notes for the next unit

Not contract text. Unit F5a, 2026-12-07; step 0 measured Spark 4.1.2 (provenance in every fixture row).

**Decisions.**
- **Id:** origin (`builtin`, or `session` with the registration generation) and the lower-case name; aliases
  are names of one declaration. A name, not a registration index, so it is stable across processes and
  versions; a dropped and re-created session function gets a new generation. Display: `builtin.abs`,
  `` builtin.`+` ``, `session#7.my_fn` (a name outside `[a-z0-9_]` back-quoted, back-quotes doubled).
- **One id per name.** Overloads are the declaration's signatures, told apart by argument count, as Spark's one
  builder per name is; no two signatures accept one count. A resolved signature stores its argument types, so
  the overload is known.
- **Coercion seam.** A parameter is an `Expect` (membership and Spark's printed name only). The rule asks the
  analyzer's `Coercion`: `implicit(from, expect, site, mode)`, `common(types, kind, mode)`,
  `may_be_null(from, to, mode)`. `Site::Rule(name)` names a function-specific coercion rule (measured: `date_add`,
  `mask`, `concat` and arithmetic convert differently from `ImplicitTypeCasts`). The tables answer in
  `repark-semantics-spark`. Spark prints an implicit cast as its child and a replaced NULL argument as `NULL`.
- **Mode:** a declared subset per function. A declaration lists the facets it reads; binding keeps those only.
- **Determinism:** deterministic, fixed per query (12 built-ins), free per row (16).
- **Can fail:** `Failure { with_ansi, without_ansi }`, required, no default; a failure that differs by mode needs
  `Facet::Ansi` in the reads. A bound call stores `can_fail` for its mode.
- **Lambdas:** `TypeRule::variables` gives a lambda's variable types from the other arguments; the analyzer
  binds the body; `resolve` reads the body's type from the lambda argument.
- **Refusals** carry the condition, the parameters known from types, and the conversions applied before the
  refusal; `Refusal::to_error(CallText)` fills the call's text (`Fill::Call`, `Fill::Argument`,
  `Fill::Function`). A declaration carries its display name and style (`SQRT`, `(NOT x)`).
- **Bounds:** at most `MAX_ARGUMENTS` (65,536) arguments (`REPARK_FUNCTION_ARGUMENTS_TOO_MANY`), types at most
  `repark_types::MAX_NESTING` deep, no field metadata or field id in a signature type (`REPARK_FUNCTION_INVALID`).
- **Stored form (unit F4):** `(function builtin "abs")`, `(function (session 7) "f")`; `(mode [(ansi true)
  (time_zone "UTC") ...])`; `(signature :id ID :arguments [T ...] :output (value T N)|(columns [(column "n" T N)])
  :mode MODE :can_fail B)`. The reader goes through the checking constructors, so a damaged or invalid text is
  refused with the constructor's error as the cause.

**Public items.**

| Item | For |
|---|---|
| `FunctionId`, `Origin`, `MAX_NAME` | the plan, `EXPLAIN`, the executor's table |
| `Mode`, `Setting`, `Facet`, `TimestampKind` | the analyzer builds a mode from the settings snapshot |
| `Expect`, `Site`, `CommonKind`, `Coercion`, `Converted`, `Conversion` | the seam `repark-semantics-spark` implements |
| `TypeRule`, `DataRule`, `Arguments`, `ResultType`, `Linear`, `Nullable`, `ListStyle`, `NamedRule`, `ResolveFn`, `VariablesFn` | a family's rule |
| `Argument`, `RuleInput`, `Bound`, `Output`, `Column`, `Variable` | a rule's input and answer |
| `Refusal`, `Fill`, `CallText`, `CallStyle`, `unexpected_input`, `wrong_count`, `ordinal`, `quoted_id`, `quoted_type` | refusals in Spark's terms |
| `Declaration`, `Kind`, `AggregateShape`, `WindowShape`, `GeneratorShape`, `WithinGroup`, `Frame`, `Place`, `Signature`, `Parameter`, `Properties`, `Determinism`, `Failure` | what a family writes |
| `ResolvedSignature` | what the logical plan stores |
| `FunctionLookup`, `Written`, `Resolved`, `Slot`, `DOC_ROOT`, `MAX_ARGUMENTS` | the analyzer's lookup |

Traits: `Coercion` 3 methods, `FunctionLookup` 4 (one provided: `resolve`).

**What the logical plan stores for a call:** the `ResolvedSignature` (id, argument types after conversion, the
output with nullability, the restricted mode, `can_fail`), the argument expressions with every conversion as an
explicit cast, and, for a lambda, its bound body.

**What a family writes to declare a function:** `Declaration::new(FunctionId::builtin(name)?, aliases, kind,
signatures, rule, Properties { determinism, failure, null_intolerant, foldable, named_arguments, reads })`,
then `with_display` when Spark prints another name or an operator. The rule is a `DataRule` where regular
(`Arguments::Each` with one `Expect` per parameter and a site, or `Arguments::Common`; a `ResultType`; a
`Nullable`), else a `NamedRule` whose name identifies it; a rule is never serialized by value.

**Measured.** 437 of 529 built-ins hold their rule as data (fixed 363, argument 42, by type 26, array of 4,
element 2); 92 (17.4 %) need a function (57 unprofiled, 12 higher-order, 8 generators, 9 multi-argument, 6
table-valued). The sample's stand-in coercion is built from the measured cells (conversions seen, cast
nullability measured); a key answered two ways fails the test. The real tables are `repark-semantics-spark`'s.

**From the orchestrator's review of the interface (2026-12-07), for the analyzer units.** `FunctionLookup::resolve`
takes one name. Spark also resolves a qualified function name (`system.builtin.abs`, a catalog's function): the
unit that binds calls (A3) decides whether the lookup takes name parts or the analyzer strips a known prefix,
and measures it. The stored form of the id, the mode and the resolved signature is added with the logical plan
(F4), on the shared machinery of unit T1.

**Type texts in the tests (unit P2b).** `repark-types` no longer reads type texts; the cells read a Spark type text
with `repark_parser_spark::parse_data_type` (a dev-dependency, invisible to the product graph) and turn the parser's
written type into a `DataType` through the stored form (`print_value`, then `read_value`), so the tests name no plan
spec type. The edge adds one line to `Cargo.lock`.
