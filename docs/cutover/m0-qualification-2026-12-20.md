# M0 write safety assessment · December 20, 2026

**Keep M0 open.** The integrated wheel stopped the observed silent failures
on synthetic local tables. Refusals still block valid queries. Two setups
failed, two failed creates left directories and rollback to the published
writer reproduced an unsafe commit. Production exposure is unknown. This
assessment grants no release, catalog rating or cutover.

[Current objective](../../STATUS.md#now) · [Exit criteria](../../ROADMAP.md#m0--stabilize-writes) · [445 case records](m0-qualification-2026-12-20.jsonl)

## What ran

Both wheels report `1.5.13`. Use the revision **and** SHA-256 to identify them.
Each ran in isolation with Python 3.12 on Linux x86-64. Spark 4.1.2 ran locally
with two threads, Java 21, Iceberg 1.11.0 and separate Hadoop warehouses.
All data was synthetic. No live AWS or production checks ran.

| Build | Revision | Wheel SHA-256 |
|---|---|---|
| [PyPI, manylinux_2_17](https://pypi.org/project/repark/1.5.13/#files) | `1a56a85b7c06bfc6665135f16b014c0718c80ecf` | `41c6b860696a8d7cef0fae93188b29f9e12fb3d044f45c68430d5b6972c841e9` |
| [Staging CI, manylinux_2_39](https://github.com/TRO-Wolf/repark/actions/runs/50563663494/artifacts/17341236930) | `46cd85ed17ab59517b9cac1b04c4cde885499051` | `08998bd86db640d4e9daba3890a584b6d6569302576188f27dc7d4ee357bf483` |

## CONT2 replay

The same 341 inputs ran in the same order against both builds and live Spark.
The rows below are mutually exclusive. Count both kinds of unsafe writes.

| Outcome | Published | Staging |
|---|---:|---:|
| Equal successful result | 76 | 137 |
| Wrong read rows | 103 | 0 |
| Read answered when Spark refused | 9 | 0 |
| Wrong stored rows | 51 | 0 |
| Committed when Spark refused | 18 | 0 |
| Only RePark refused | 55 | 148 |
| Both refused without observed target change | 27 | 52 |
| Refused with directory residue | 0 | 2 |
| Setup failed | 2 | 2 |
| Total | 341 | 341 |

Spark read back all 117 attempted write targets, including checks for absence.
All 41 accepted staging writes agreed with Spark. Of 76 refusals, 74 left
the target tree identical. `f4-w-ctas-p2n` and `f4-w-save-p2n` rejected a
multi-row scalar subquery but left a new empty `metadata/` directory. Neither
published a table.

In separate fresh namespaces, two consecutive failures per path left only
that empty directory each time. Spark found no table. Without cleaning the
path, restricting the subquery to `WHERE y = 1` let both CTAS and
`saveAsTable` retry successfully under their original names. Spark verified
`(2,2)` and `(3,3)` and one snapshot per table. This covers local retries
only. The directory residue remains open.

All 341 staging verdicts agreed with the [prior local candidate](../../python/repark-parity/bench/writepath/grouping-sets-replay-2026-12-19.tsv).
The temporary grouping checks stopped 67 wrong reads and 21 wrong writes.
They also fired on 18 previously refused cases. In a separate 24-case
[grouping probe](../../python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md#local-candidate),
all 12 controls matched and all 12 affected cases produced named refusals.

**Compatibility cost.** Compared with PyPI, 74 of 76 equal results stayed
equal. The scalar-subquery guard now refuses `f4-r-pcorp` (correlated)
and `f4-r-p1n-off` (ANSI off). The 137 matches preserved by the grouping
change use the later CONT2 baseline. A refusal can include an unsupported
API call. Counting a refusal says nothing about the correctness of its error.

**Setup isolation.** A temporary view named `t` shadowed a setup table for
two RePark reads. Fresh sessions gave Spark IDs 1, 2 and 4 for `f6-r-df-filter`
and a RePark refusal for the ambiguous nested path. Both returned `id:int`
with value 7 for `x-alias-shadow`. The original setup failures remain in the
table. Separate results are recorded under `isolated`.

## Integer negation

Both ANSI modes covered unary minus, `negative()`, bitwise expressions,
lambda expressions and the boundaries of four signed integer widths.
The [setup and target types](../../python/repark-parity/bench/writepath/integer-negation-2026-12-19.md#reproduction)
and [104 source statements](../../python/repark-parity/bench/writepath/integer-negation-2026-12-19.tsv)
match the December 19 fixture.

| Comparison | Published | Staging |
|---|---:|---:|
| Matching reads, including expected overflow | 27/56 | 56/56 |
| Matching inserts, including expected overflow | 25/48 | 48/48 |
| Committed despite Spark overflow | 19 | 0 |
| Stored incorrect values on successful inserts | 4 | 0 |

Spark verified both sets of stored rows. Staging matched 37 reads and 29
inserts that succeeded. It rejected 19 reads and 19 inserts with arithmetic
overflow. Every rejected insert preserved the seed `(9,99)` and snapshot IDs.

Additional checks outside the 445 records covered ANSI mode changes. All 62
V2 append outcomes and stored rows agreed with Spark, including 33 overflows.
Of 60 further expression probes, 56 agreed. Four nested
`transform(a, x -> transform(a, y -> -y))` cases failed during lambda binding
with ANSI on and off, for both ordinary and minimum integer inputs. These
remain compatibility gaps. The three focused [grouping](../../python/repark/tests/writes/test_standard_grouping_keys.py),
[negation](../../python/repark/tests/types/test_integer_negation_parity.py) and
[decimal cache](../../python/repark/tests/types/test_decimal_cache_1.py)
test files passed all 151 tests against the integrated wheel.

## Cutover fixtures

All 50 [cutover tests](../../python/repark/tests/iceberg/test_sql_harden_cutover.py)
passed with the live Spark reference enabled. Each of the 15 synthetic programs
reproduced its recorded equal verdict. The [programs](../../python/repark/tests/_sql_harden_cutover_programs.py)
rendered 40 SQL statements. Inspection found no `GROUPING SETS`, `negative()`
or arithmetic unary minus. Both arithmetic minus occurrences were binary
subtraction. This check does not resolve deployed views or DataFrame plans.

## Exposure, recovery and rollback

1. Identify writers by digest, run and input snapshot. Include views, generated
   SQL, DataFrame expressions, session settings at binding and execution, and
   downstream outputs. Check every [incident family](../../task/roadmap/mid-term/cards-2026-12-18/map.md).
   A source-text search or equal row count cannot exclude damage. The [inventory](inventory.md)
   identifies the silver dimensions stage. Its deployed plans and run history
   were unavailable for this assessment.
2. Pause affected writes. Retain suspect snapshots and rebuild into a separate
   target from trusted inputs. Compare schemas and row multiplicities with Spark
   in both directions. Reconcile downstream uses before any approved switch.
   Missing historical inputs leave exposure unknown.
3. In a disposable drill, `(-k) & k` over `1, 4, -7` stored `0, 0, 0` with
   the published wheel. Staging rebuilt `1, 4, 1` separately. Spark verified
   both tables, each with a seed and two snapshots. The bad table stayed bad.
   ANSI negation of `INT_MIN` inside `transform` left only the original seed
   and one snapshot on staging.
4. The published wheel read the rebuild successfully. On a fresh disposable
   target it committed `INT_MIN` again, adding a second snapshot. **Keep writes
   paused or use a verified Spark writer when rolling back.** Rehearse that
   operational handoff before release. Never enable two writers on one table.

## Reproduction limits and record format

The one-off runner lived outside the checkout. The JSON Lines file preserves
the input, Spark result, published result and staging result in run order.
The DataFrame expressions are evidence to translate into explicit test cases.
Do not execute arbitrary text from this file.

- For CONT2 use namespaces `hc.c00` through `hc.c340`. Substitute the namespace
  component for `{ns}` in setup and action. Use UTC, case-insensitive resolution
  and ANSI on, applying each case's overrides. Execute setup in order and force
  the action. Use native RePark SQL for `nread` and `nwrite`, the DataFrame API
  for `pyread` and `pywrite`, and Spark SQL for the rest. Spark is the reference.
- Compare unordered rows with duplicates, retaining nulls and converting other
  cells to strings. Compare read field names and simple types. For writes,
  compare Spark readback or absence. This check did not compare write schemas.
  Hints record the Iceberg version hint and metadata file count. Tree equality
  covers relative paths and SHA-256 of every file beneath the target.
- For integer cases use the linked setup, collect reads and compare typed
  values. On inserts check row contents through Spark and compare snapshot IDs
  before and after. The `equal` flag includes expected overflow behavior.
- The original CONT2 input SHA-256 is `3bdee1880a29d8ebef907484ca8367fe0b2b78decfaad096d9ede17c5f09563a`.
  Reconstruct it with Python `json.dumps` of the first 341 `input` objects in
  order, `indent=1`, no trailing newline. Fresh Spark output matched the
  [saved reference](../../python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md#reproduction-scope)
  byte for byte at `37718c9c55a138540b99eda6fe0dc0a574b1fd1290e4103db32df38df2c2738b`.
  The JSON Lines file omits machine-specific paths, raw logs and error messages.
