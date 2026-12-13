# repark-plan-logical: the bound plan, where a column is an id

**Ring 1 (contracts) of RePark's own engine.** Status: first code, engine unit F4, on F0's skeleton.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Notes for the next unit

Not contract text. Unit F4, 2026-12-07. Step 0 measured Spark 4.1.2 (ANSI on, zone UTC) on the 50 non-DDL golden
statements of `repark-plan-spec`; Spark refuses 19, 28 and 47, and the other 47 are bound here. DDL stays on its old
route until stage S5.

**Files.** `id.rs` (`ColumnId`, `Ids`, `Column`), `table.rs`, `expr.rs`, `plan.rs` (operators, `shows`),
`statement.rs` (roots), `build.rs`, `walk.rs`, `validate.rs` and `validate/` (`exprs.rs`, `plans.rs`, `tests.rs`),
`invariant.rs`, `explain.rs`, `text.rs` and `text/` (`write.rs`, `read.rs`). Tests: `tests/generated/` (generator,
mutators, coverage, limits) and `tests/golden/` (47 statements, `plans/NN-name.txt`: the text, `EXPLAIN` with
types, the stored form; `PLAN_LOGICAL_BLESS=1` rewrites; `tests/fixtures/spark_outputs.tsv` the Spark cells).

**Kinds and who makes an id.** A rename makes no id; names live only in the output.

| Kind | Makes ids | Shows its parent |
|---|---|---|
| `Scan` | one per column read (a self-join has two sets) | its columns |
| `Values` | one per column; no column and one row is `SELECT` without `FROM` | its columns |
| `Project` | each `Define`; a `Keep` passes its id | its items |
| `Filter`, `Sort`, `Limit` | none | the input |
| `Join` (inner, left, right, full, semi, anti) | none | both sides, the nullable side nulled; semi and anti the left |
| `DependentJoin` (inner, left, semi, anti, single, mark) | the mark column | outer, then inner (nulled for left and single) |
| `Aggregate` | each `Define` key, each call, the grouping id of `Sets` | keys (nulled when a set leaves one out), calls, grouping id; a set naming a key the aggregate lacks is `Invariant::OneProducer`, a grouping id that is not a never-null bigint is `Invariant::Types`, and each side of both rules has a test in `validate/tests.rs` |
| `Window` | each call | the input, then the calls |
| `Generate` | each output column | the input, then the columns |
| `SetOperation` (union n-ary, intersect, except) | one per position | its columns |
| Roots: `Query` (the output), `Insert`, `Delete`, `Update`, `Merge` | none | not an operator |
| Expressions: column, outer, lambda variable, literal, call, cast, `CASE`, field, element, lambda, subquery | a lambda makes its parameters | |
| `AggregateCall`, `WindowCall` (held by their operators only) | none | |

**Decisions** (step 0 item 2; the full text and the measurements are in the unit's records).
- **Nullability above an outer join:** one id, the nullability stored at each reference and checked against what
  the operators in between show (Spark's `withNullability`, PostgreSQL's nulling relations). A grouping key is
  nullable when a set leaves it out (measured: a key in every set stays not null).
- **Correlation:** a subquery used as a value is an expression that carries its plan and its correlation (the
  ids of its immediate outer scope that it uses); `LATERAL` is the dependent join. An outer reference states its
  depth: 1 is the scope that holds the subquery. Lowering will produce the semi, anti, single and mark kinds.
- **Row changes:** a target `Scan` with exactly one `RowId` column; conditions and assignments over ids; an
  assignment is (field ordinal, struct path, value, null check): its store conversion is a store `Cast` in the value, and the null check (Spark's `AssertNotNull`) is set where a nullable value meets a NOT NULL field; merge clauses in order, each seeing what its kind may see.
  Copy-on-write or merge-on-read is chosen when the row change is lowered (S3), by the bridge's write entry in S2.
- **Insertion:** one source id per target field in table order; a static partition value is a source column; a
  replace condition is over a scan of the target. **Output:** the `Query` root, duplicate names allowed.
- **Expressions:** own kinds where evaluation is not a call or no registry function exists; everything in Spark's
  registry is a call by id (`and`, `or`, `not`, `in`, `between`, `like`, `collate`, `if`). A cast carries its kind
  (explicit, try, store, implicit) and its `Mode`. Types and nullability are stored on every node.
- **Tables:** catalog (named or the session's), name parts, schema and metadata schema with field ids, the
  snapshot read, a selector (current, snapshot, timestamp, branch, tag, version). Columns come by ordinal.
- **Ids:** `ColumnId(u64)`, minted by an `Ids` value; plans are equal with the same ids.
- **Join hints** are not kept (a physical request); a CTE is inlined with fresh ids. **Outside:** a CTE whose body
  is not deterministic and is read twice needs a shared relation; `TABLESAMPLE`, recursive CTEs, pivot (bound
  away by the analyzer or refused) until a unit adds them.

**Bridge (stage S2), from the probes of unit A0.** Scan by provider handle and an id projection; session relations
by handle; `Values`, `Project`, `Filter`, `Sort`, `Limit`, `Join`, `Window`, `Aggregate` (the analyzer binds grouping sets since unit GS1; the bridge measures them after B1) and set operations (a projection to the new ids after `Union`) to their DataFusion operators; the
output as a projection, or a batch rename when names repeat. Calls and aggregate and window calls by handle;
`Cast`, `Case`, field access, subqueries (`Exists`, `InSubquery`, `ScalarSubquery` with outer columns) to their
expressions. Delete and update by probe 3's plan entry. **Not bridged in S2, the statement stays on its old
route:** time travel and branch reads, metadata and row-id columns in a query, lateral joins, generators other than
`range` and today's `explode` handle, lambdas, outer references deeper than 1, `MERGE` (B2 adds its entry).

**The stored form.** `repark_error::text`, as the plan spec's. A statement or operator is `(Kind :field VALUE ...)`
with every field named (`Query`, `Insert`, `Delete`, `Update`, `Merge`, `Scan`, `Values`, `Project`, ...); a
table is `(table :catalog (named "c")|session :name [..] :schema [..] :metadata [..] :snapshot N|- :selector ..)`;
a column `(column #ID "label" TYPE NULLABLE)`; a scan column `(read COLUMN (field N)|(metadata N)|row_id)`.
Expressions are positional: `(col #ID T N)`, `(outer #ID DEPTH T N)`, `(var #ID T N)`, `(lit VALUE)`,
`(call SIGNATURE [ARGS])`, `(cast E T N KIND MODE)`, `(case [(when C V)] ELSE|- T N)`, `(get_field E ORD T N)`,
`(get_element E KEY MODE T N)`, `(lambda [COLUMNS] BODY)`, `(subquery scalar|exists|(in [E])|(quantified E SIG
any|all) PLAN [IDS] T N)`. Types, values, signatures and modes use their crates' forms. One generic writer serves
the printer and the depth measure, so the validator and the reader count the same groups. An assignment's null check is a `(checked)` group after its value, written only when set; `EXPLAIN` prints `not null` before the value.

**The nesting bound.** `repark_error::stack::PLAN_NESTING_LIMIT` (4,096 groups of the stored text). `nesting`
measures it (64 groups on the caller's stack, deeper on a sized one); the validator, `explain` and `to_text`
refuse past it with invariant 10, the reader refuses at the tokenizer. Nodes clone, compare and print through
`repark_error::stack`'s `Deep`; `walk` and `Plan::shows` use explicit stacks.

**Validator checks** (`validate`, `REPARK_PLAN_INVALID` naming the invariant, the operator path and the id):
2 a second producer, a reference no input shows; 3 a type or nullability unlike what is shown, call arguments
unlike the signature (`equals_ignore_compatible_nullability`), a non-boolean condition, store and set-operation
types; a nullable assigned value into a NOT NULL field without its null check; a cast of any kind (explicit, try, store, implicit) stored not null over an input that may be null; a `TRY` cast over a not-null input keeps the not null the dialect gives (Spark types it so when the cast cannot fail); a set operation's first input fits its output (`equals_ignore_compatible_nullability`, names compared), a later input of `UNION` fits its output by position: same structure and field count, each nullability no wider than the output's, field names not compared (`by_position`); the later input of `INTERSECT` and `EXCEPT` with nullability ignored (`equals_ignore_nullability`), because their rows come from the first side (VAL1). 4 an outer reference at the wrong depth, a correlation list unlike the uses; 5 a target without exactly one
row identifier, an output or insertion naming one, overlapping assignments, a merge action that does not fit its
clause, an inserted row that misses a field, a null check that no nullable value needs; 6 a scan or assignment of a field the table lacks or types
differently; 8 an output naming an id its input does not show; 10 the bound. Invariants 1, 7 and 9 hold by
construction: no reference holds a label, the lint and `check-engine-match-arms`, review. The two lambda-scope tests are in `validate/tests.rs`.

**Labels.** Taking or returning one: `Ids::column` (mints), `Column::label`, `Scan::of` (field names as labels),
`Statement::query` and `OutputColumn::name` (names attached to given ids), `Statement::output`, `explain`. None finds
a column by it (`tests/golden`: `no_public_function_finds_a_column_by_its_label`).

**From the orchestrator's review (2026-12-07), for the analyzer units.** Two checks the validator does not make
yet, by the builder's own account: the key type of an element access, and a lambda variable seen inside a
subquery in the lambda's body. Not expressible in this plan yet, so a statement that needs one stays on its
old route: `TABLESAMPLE`, a recursive CTE, and a CTE read twice whose body is not deterministic (it needs a
shared relation). Each is added by the analyzer unit that first meets it, with its Spark measurement.
