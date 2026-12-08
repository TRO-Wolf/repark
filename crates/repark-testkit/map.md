# repark-testkit: how the engine crates are tested against Spark and against today's path

**Beside the rings (support) of RePark's own engine.** Status: the function lookup's module (engine unit F5a) and the stored answers, the golden-file runner and the plan-spec matchers (engine unit F6a) on F0's skeleton, and the family test target with the assembled lookup of every built-in (engine unit FN1); F6b and B1 are to come.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Notes for the next unit

Not contract text.

| Module | Unit | Holds |
|---|---|---|
| `src/function_lookup.rs` (tests in `src/function_lookup/tests.rs`) | F5a | `MemoryFunctions`, the in-memory `FunctionLookup` (built-ins before session functions, one id once); `run_suite(&dyn FunctionLookup)`, the lookup's suite of 16 cases with Spark's condition and rendered message, measured on Spark 4.1.2 on 2026-12-07 (the cells are in `repark-error`'s `tests/fixtures/cells.txt`); `suite_declarations()`, the `upper`, `round`, `mask` and session `upper` the suite resolves. Every later lookup runs `run_suite` over a lookup that holds `suite_declarations()`. |
| `src/stored.rs`, `src/stored/` (`lines.rs`, `answer.rs`, `refusal.rs`; tests in `src/stored/tests.rs` and `tests/`) | F6a | `AnswerSet::load(requests, answers)`: the stored form's reader; `Answer` with `provenance()`, `request()`, `error()`, `tree()`, `columns()`, `rows()`, `printed_type()`, `printed_literal()`, `facts()`; `SparkError` (`condition()` as `repark_error::Condition`, `parameters()`, `context()`, `engine_error()`); `Rows::matches(&[Vec<Scalar>])`, in order only when Spark kept one, each value by exact identity (`Scalar::is_identical`, bits and the whole type). |
| `src/digest.rs` | F6a | `sha256`, `sha256_hex`, tested against FIPS 180-4's vectors. |
| `src/golden.rs`, `src/golden/diff.rs` | F6a | `golden::run(dir, &bless, render)`: cases `NAME.txt` (input, blank line, expected) in name order; `Report` prints a line diff (`- golden`, `+ now`). |
| `src/plan_match.rs` | F6a | `same_plan` (everything) and `same_plan_ignoring_positions` (only `@START-STOP/LINE:COLUMN` spans) over any `Text` value; `same_printed*` over printed text. `PlanDifference::path()` names the first difference, as `Query.query/Filter.condition/Binary.right`, or a `[i]` list element. |
| `src/source.rs` | F6a | `Source::new(text).at("x")`, `nth`, `after`, `all`: a plan-spec `Origin` from a fragment of the statement, in characters. |
| `src/failure.rs` | F6a | `KitError`: every reader, runner and helper failure, a message that names the cell or the case. |
| `tests/fixtures/*.requests.txt`, `*.answers.txt` | F6a | 204 cells of Spark 4.1.2, recorded 2026-12-07: `grid` (20 cells of the 2026-12-06 binding grid), `analysis` (40, facade and scoreboard corpus statements), `rows` (44), `verdicts` (30), `printed` (52), `tables` (10, MERGE among them), `facts` (8); unit A1 added `binding` (6 cells of its grid). |
| `tests/families/main.rs` | FN1 | The `families` test target's module list. |
| `tests/families/assembled.rs` | FN1 | The assembled lookup of every built-in (test support); a placed but undeclared name is refused as not yet supported, naming its family. |
| `tests/families/cells.rs` | FN1 | Compares every declaration with its recorded Spark cells in both modes: type, nullability, leaf conversions, display, refusal and parameters, and the counts per stored set. `SETS` holds `v2`, `f2` and `f3`; the main test also checks that each recorded difference holds exactly its pinned count, and a test asserts that set `f3` holds cells and that none is refused by name as not yet; `Tally::not_yet_by` counts not-yet cell-modes per function; `CAST(NULL AS INT)` is read; `split_call` lives in `arguments.rs`. |
| `tests/families/known.rs` | FN1 | The named classes the declaration shape cannot hold, each with its reason, and `KNOWN_EXACT`, the printing-only classes; `RECORDED`, the named known differences (name, kind, field excused, cells, both answers pinned, cell-mode count). |
| `tests/families/literals.rs` | FN1 | Reads the literal arguments the recorded questions write, a `BD` decimal literal among them. |
| `tests/families/failure.rs` | FN1 | No declaration claims less than able to fail in both modes; the executed edges are read. |
| `tests/families/forms.rs` | FN1 | Direct forms of the second fix's items 2 to 6: an integral literal beside a decimal, two strings under ANSI, array insertion nullability, mask characters, binary predicates, foldable non-literals. |
| `tests/families/lookup.rs` | FN1 | The lookup suite on the assembled lookup; not-yet and unknown-name refusals. |
| `tests/families/placement.rs` | FN1 | The registry test (529 names, placed once, declared only in their family), the alias test both ways, the two seeded placement tests. |
| `tests/families/totality.rs` | FN1 | Every declared rule over every pair of type classes, a triple sample, deep types and long lists on a 2 MiB stack. |
| `tests/families/printing.rs` | FN1 | Spark's double text (`java_double`) and the printing-only comparison of two refusals (`collation_printing`). |
| `tests/families/properties.rs` | FN1 | No declaration claims foldable or null-intolerant; a declared deterministic function is deterministic on Spark (`properties.tsv`). |
| `tests/families/shapes.rs` | FN1 | Every aggregate and window declaration's shape against the clauses Spark accepts (IGNORE NULLS, RESPECT NULLS, DISTINCT, FILTER, WITHIN GROUP, OVER). |
| `tests/families/arguments.rs` | GEN1 | Reads the argument texts: typed literals (Y, S, L, F, D, BD suffixes; dates and timestamps as days and microseconds; TIME; ANSI intervals; `X''`; `\uXXXX`), `CAST(NULL AS T)`, `coalesce(value)` as foldable, `array`, `map`, `named_struct` containers; printed as a refusal prints them; `split_call`, `split_arguments`. |
| `tests/families/declared.rs` | GEN1 | `declared.tsv` equals the assembled lookup both ways: per name its id, family, kind, argument counts (`N+` if repeated) and lambda positions. |
| `tests/families/generated.rs` | GEN1 | `GENERATED` (`g1`, `c1`) and `judge_set`: the first tuple of each cell, both modes; a row per differing cell and mode (`both` if the modes agree) with field `accepts`, `refuses`, `condition`, `parameters`, `type`, `nullability`, `conversion`, `name` or `not-yet`. Tests: rows equal `differences.tsv`, not-yet counts `not-yet.tsv` (`REPARK_REWRITE_DIFFERENCES=1` rewrites both); `REPARK_FRESH_SET` compares a set. An unread cell or a crash fails. |
| `tests/fixtures/families/placement.tsv` | FN1 | The placement of the 529 registry names. |
| `tests/fixtures/families/` `b1a`, `b1b`, `b2`–`b7` `.requests.txt` (8 files) | FN1 | Typing questions over the population view; `b5` holds no `fn.lit.13`, `fn.lit.15`–`18`, `26` or `31` (`uniform` and `randstr` over `CAST` literals, unread). |
| `tests/fixtures/families/` `b1a`, `b1b`, `b2`–`b7` `.answers.txt` (8 files) | FN1 | Spark 4.1.2's typing answers, both modes. |
| `tests/fixtures/families/` `e1a`, `e1b`, `e2a`–`e2f`, `e3`–`e11` `.requests.txt` (17 files) | FN1 | Executed edge questions for can-fail. |
| `tests/fixtures/families/` `e1a`, `e1b`, `e2a`–`e2f`, `e3`–`e11` `.answers.txt` (17 files) | FN1 | Spark's executed edge answers, both modes; the messages of `e1a`, `e1b`, `e2d` and `e11` hold no Java stack trace, and object ids read `o<id>`. |
| `tests/fixtures/families/` `p2a`, `p2b`, `p3a`, `p3b`, `p4a`, `p4b` `.requests.txt` (6 files) | FN1 | The independent review's probe cells (Spark 4.1.2, this machine), copied from its clone. |
| `tests/fixtures/families/` `p2a`, `p2b`, `p3a`, `p3b`, `p4a`, `p4b` `.answers.txt` (6 files) | FN1 | Spark's answers to those probe cells, both modes. |
| `tests/fixtures/families/` `q1`–`q7` `.requests.txt` (7 files) | FN1 | This round's typing cells: orderability, lag, lead, ntile, rounding scales, nullability, collation through containers, seeded random functions and the aliases. |
| `tests/fixtures/families/` `q1`–`q7` `.answers.txt` (7 files) | FN1 | Spark's typing answers to those cells, both modes. |
| `tests/fixtures/families/properties.tsv` | FN1 | Spark's foldable, deterministic and nullIntolerant per declared name and argument count over literal arguments, both modes; no row for the 13 window and generator functions (`lag`, `lead`, `ntile`, `row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `explode`, `explode_outer`, `posexplode`, `posexplode_outer`, `json_tuple`). |
| `tests/fixtures/families/shapes.tsv` | FN1 | Spark's verdict on IGNORE NULLS, RESPECT NULLS, DISTINCT, FILTER, WITHIN GROUP and OVER per aggregate and window name, both modes. |
| `tests/fixtures/families/cannot-fail.md` | FN1 | Candidates for a later stage, not in force; no test reads it. |
| `tests/fixtures/families/` `v2.requests.txt`, `v2.answers.txt` | FN1 | 51 cells of the second review (verify2 populations n1 to n4), copied verbatim; each tests a fixed rule or a recorded difference. |
| `tests/fixtures/families/` `f2.requests.txt`, `f2.answers.txt` | FN1 | 5 cells recorded on Spark 4.1.2 in the fix round: `round` and `bround` with a `DEL` in the scale string, `ntile(CAST(NULL AS INT))`. |
| `tests/fixtures/families/` `f3.requests.txt`, `f3.answers.txt` | FN1 | 19 typing cells: six arithmetic functions over two strings of different collation, `array_append`, `array_prepend` and `array_insert` with `NULL` over nested containers, `mask` with two- and four-byte one-character replacements; Spark 4.1.2's typing answers, both modes. |
| `tests/fixtures/families/declared.tsv` | GEN1 | The declared names, read by the generator. |
| `tests/fixtures/families/corpus-forms.tsv` | GEN1 | The 1,337 whole-call forms (function, corpus count, argument shapes) covering 99% of the 7,246 corpus calls no stored cell covered, most used first. |
| `tests/fixtures/families/` `g1.requests.txt`, `g1.answers.txt`, `c1.requests.txt`, `c1.answers.txt` | GEN1 | `g1`: 4,000 calls, seed 1; `c1`: one call per corpus form; Spark 4.1.2 typing answers, both modes. |
| `tests/fixtures/families/differences.tsv` | GEN1 | Every differing cell of `g1` and `c1`: set, cell, mode, function, field, engine's and Spark's answer. |
| `tests/fixtures/families/not-yet.tsv` | GEN1 | Not-yet cell-modes per set and function, every set. |

**The stored form.** UTF-8, one fact per line: a key, a tab, fields escaped by `repark_error::text::escape`. A cell is
`cell ID` .. `end`. A type, field or value is one field in `repark-types`' stored text form. A request: `kind K`,
`entry E` (verdict: `statement`, `expression`; printed: `type`, `literal`), `setting KEY VALUE`*, `catalog iceberg`?,
`setup SQL`*, `question TEXT`, `read TABLE` (table only). An answer: `request SHA256`, `spark`, `iceberg`?, `recorder`,
`recorded` (UTC), `setting KEY VALUE`* (only those unlike Spark's default, the session zone always, places as
`<warehouse>`), `catalog ice iceberg hadoop`?, the request's `kind`, `entry`, `setup`, `question`, `read`, then
`outcome answered|refused|unrecorded`, the body, `digest SHA256`, `end`. The order is fixed; the reader refuses another.

**The kinds.** `verdict`: Spark's parser alone, `tree` lines (`treeString`, `#N` as `#x`). `columns`: the analyzer
alone, `column FIELD` + `printed SIMPLE CATALOG SQL`. `rows`: the query run, columns, `order kept|sorted` (Spark's own
golden rule on the analyzed plan), `row V...` + `literal` (Spark's `Literal.sql` of the row). `table`: the change run,
then the table read, rows sorted, after a refusal too. `printed`: `type T` or `value V` + `literal`, with
`printed SIMPLE CATALOG SQL NAME`. `facts`: `fact NAME VALUE` (`setting KEY` today). `binding` (unit A1): the
analyzer alone, `columns`' lines, then `bound E` per projected item and `where E` per filter, each column as
`(col N)`, its ordinal in the one relation read, each extraction a step (`field`, `fields`, `item`, `value`);
read by `Answer::binding()` (`Binding`: `columns`, `bound`, `filters`). `typing` (unit A2, `src/stored/typing.rs`):
entry `unary`, `binary` or `ternary`; `column FIELD` per population column, then `tuple I,J MODES` with
`typed TREE TYPE NULLABLE NAME`, `refused CONDITION k=v...` or `unheld REASON`, `MODES` being `both`, `ansi` or
`legacy`; read by `Answer::typing()` (`Typing`: `columns`, `tuples`, `find(tuple, ansi)`). A refusal: `python`, `java`,
`condition`, `sqlstate`, `template`, `parameter`*, `context fragment|position`, `object`, `fragment`, `summary`,
`message`, `shown`. `unrecorded` with a `reason` is a failure the recorder kept; a test that reads it gets an error.

**A unit adds a cell in three steps.** 1. A block in its `<set>.requests.txt`. 2. Through the kit's Spark wrapper:
`PYTHONPATH=python/repark-parity/src python -m repark_parity.recorder record <set>.requests.txt <set>.answers.txt`.
3. In a test: `AnswerSet::load(&requests, &answers)?.get("id")?.rows()?`.

**Generated sets.** `generate g1 1 4000 <dir>/g1.requests.txt` and `forms c1 <dir>/c1.requests.txt` write requests through `PYTHONPATH=python/repark-parity/src python -m repark_parity.recorder`; record them as any set. Fresh seed, nothing stored: `S=2; D=<a directory outside the repository>`; `generate fresh $S 4000 $D/s$S.requests.txt`, record it as in step 2, then `REPARK_FRESH_SET=$D/s$S cargo test -p repark-testkit --test families a_fresh_set -- --nocapture` writes `$D/s$S.differences.tsv` and `$D/s$S.groups.tsv`.

**What the digest protects against.** `digest` is SHA-256 over the answer's lines before it; `request` is SHA-256 over
the request block. The reader checks both every time, so an answer, its provenance or its copy of the request edited by
hand, a deleted digest, a stale answer after its request changed, a missing answer and an orphan answer are each an
error that names the cell. A deliberate forger can recompute a checksum: the second line is `verify`, which asks Spark
again and compares, run by the nightly over a sample.

**Commands.** `record` (writes only a new file; an unchanged cell keeps its bytes; a changed answer prints both and goes
to `.new`, exit 1, unless `--replace`), `check` (digests and binding, no Spark), `verify` (asks again, writes nothing);
each takes `--only ID,ID`. Golden files: a test passes `golden::bless_list(std::env::var("REPARK_GOLDEN_BLESS").ok()
.as_deref())`; only the named cases are rewritten, and a name that is no case is an error.

**Measured, not followed (cards).** `Scalar::sql` differs from Spark's `Literal.sql` in three cells, kept by name in
`PRINTED_UNLIKE_SPARK`: Spark appends `typeName.substring(6)` to a CHAR or VARCHAR value (`'ab  ')`, `'ab'r(5)`), and
prints a TIMESTAMP in the session zone where `repark-types` prints UTC (`rows.session_zone`).
| `src/catalog_lookup.rs` (`fixture.rs`, `suite.rs`, `tests.rs` beside it; cells in `tests/fixtures/catalog_lookup.tsv`) | F5b | `MemoryCatalog`, an in-memory set of catalogs that implements both `Catalog` (ready futures) and `RelationLookup`: `Style::Session` folds names when case-insensitive and takes one namespace part (`REQUIRES_SINGLE_PART_NAMESPACE`), `Style::Iceberg` is exact and reads `branch_`, `tag_`, `snapshot_id_` name parts; snapshots with commit times, branches, tags, `commit` for a new snapshot, temporaries. `suite_catalog()` is the suite's fixture (`spark_catalog.default.t`, `.sdb.t`, view `pv`; `ice.ns.t` at two snapshots with branch `b` and tag `tg`, `mor`, `mixed`, `t3`, `sorted`, `ice.other.t`; temporary `t`, `tv`, global `gv`). `run_suite(&dyn RelationLookup)`, 60 cases, each citing its Spark 4.1.2 cell (154 cells recorded 2026-12-07, checked by `every_case_cites_what_spark_answered`); a found table is also scanned and validated with its field ids. The suite passes over the catalog and over a `Descriptions` loaded from it; a view body loads in a next round under `Context::inside` (measured: `pv` reads the table `t`, never a later temporary `t`). |
