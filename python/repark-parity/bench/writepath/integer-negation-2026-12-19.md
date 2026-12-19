# Integer negation and Iceberg writes, December 19, 2026

Spark 4.1.2 read the two engines' local Iceberg 1.11.0 tables independently.
Each cell below counts a match only when the read types and rows, or the
write outcome and stored rows, agree. A rejected RePark insert must also
leave the original snapshot list intact. Both ANSI settings are included.

| Build | SELECT | INSERT | Unexpected commits | Wrong stored values on accepted writes |
|---|---:|---:|---:|---:|
| PyPI 1.5.12 and 1.5.13, each | 27/56 | 25/48 | 19 | 4 |
| Staging `f9373341f9` | 27/56 | 25/48 | 19 | 4 |
| #1628 `eb10f85b2a` merged locally with staging | 45/56 | 37/48 | 11 | 0 |
| Local corrections in this change | 56/56 | 48/48 | 0 | 0 |

The [comparison rows](integer-negation-2026-12-19.tsv) show the Spark result,
with `=` for a match. The two published Linux x86-64 wheels and staging
produced byte-identical records, shown once under `staging`. The staged wheel came from run `50527247808`, artifact
`17326825146`. The merged tree before corrections was
`d11e0f7ae2331707114415180ac0621a64ec2c39`. Both local builds used the locked
Rust dependencies and Python 3.12.

## Reproduction

Use separate temporary Hadoop catalogs per engine. In each, run the setup below.

```sql
CREATE NAMESPACE hc.ns;
CREATE TABLE hc.ns.src (id INT NOT NULL, a INT NOT NULL, b INT NOT NULL) USING iceberg;
INSERT INTO hc.ns.src VALUES (1,1,0),(2,2,1),(3,3,2),(4,4,5),(5,-7,3),(6,0,6);
CREATE TABLE hc.ns.boundary (id INT, n INT, b INT, k INT, v BIGINT) USING iceberg;
INSERT INTO hc.ns.boundary VALUES
  (1,-128,-32768,-2147483648,-9223372036854775808),
  (2,127,32767,2147483647,9223372036854775807),
  (3,NULL,NULL,NULL,NULL),(4,0,0,0,0);
```

For each row set `spark.sql.ansi.enabled` as shown. Collect `source_sql` for
a read. For an insert create a fresh Iceberg table with `id INT` and `val INT`
for `id*` and `extra*`, or `val BIGINT` for the width probes. Seed it with
`(9,99)`. Append the source query using `INSERT INTO` and compare both tables
from Spark, including the seed. Check the RePark table's `.snapshots` before
and after each attempt. The local build stored 29 expected results and
rejected 19 overflows without changing the seed or snapshot list.

## What the fix covers

The analyzer can check both spellings once a lambda variable has a signed
integer type. A separate check exercises reusing a DataFrame after an ANSI
switch. Collection uses the mode when the expression was bound. For a V2
append, a final Column negation or `negative()` takes the writer's setting.
A parsed SQL minus or a negation under a subsequent projection keeps its
earlier setting. The [regression tests](../../../repark/tests/types/test_integer_negation_parity.py)
cover both directions of the switch. In the separate live comparison, all
18 collection attempts and 62 V2 append attempts agreed with Spark, including
mixed SQL and Column expressions. In `-functions.expr("-k")`, the inner
and outer operations can use different modes. Either one can raise.

The additional local write checks exercised CTAS, overwrite, replacement
and MERGE with four expressions under both settings. All 16 overflow
attempts left table files unchanged and all 16 permissive attempts wrote
the expected values. The 24 grouping-set comparisons also reproduced the
[existing results](grouping-sets-candidate-2026-12-19.jsonl) byte for byte.

The comparison with Sail at `d219a985` used `spark_unary_negate` and
`spark_negative` in `crates/sail-plan/src/function/scalar/math.rs` to check
how it selects arithmetic mode and handles safe literals. Spark supplied
the expected answers.

This sample does not qualify all writes. Four of 60 extra expression
comparisons still failed on nested
`transform(a, x -> transform(a, y -> -y))` with a lambda binding error. Rejected local CTAS attempts left an empty directory with no
table or data files. Both observations are outside the 104 comparisons.

## Exposure and recovery

The [cutover programs](../../../repark/tests/_sql_harden_cutover_programs.py)
generated 40 statements for 15 fixtures. Their only arithmetic minus was
binary subtraction. The two tracked dbt macro files do not identify the
deployed statements. No customer tables, production runs or AWS resources
were examined. Earlier versions remain unassessed.

For a suspect write, pause that statement and preserve its resolved SQL or
DataFrame plan, view definitions, ANSI settings, input snapshots and target
history. Search for negation in bitwise expressions and signed minima,
including lambda bodies. Compare complete row multisets and field types with
a Spark replay from the same inputs. For appends, start with the last known
good target and account for later writes. A count or a stored minimum alone
cannot identify bad rows. If history is missing, mark exposure unknown.

In a disposable Hadoop catalog, 1.5.13 appended three zeroes for
`(-k) & k` on inputs `1, 4, -7`. The corrected build read those saved inputs,
rebuilt into a separate target seeded with `(9,99)`, and produced `1, 4, 1`.
Spark independently confirmed the original and rebuilt tables each had two
snapshots and the original bad rows were still present.

An ANSI-on lambda negating INT_MIN also committed on 1.5.13. The corrected
build refused the same replay and left its target with only the seed and one
snapshot. Rolling back the process to 1.5.13 could read the rebuilt table,
but the overflow committed again on a separate test target. Keep affected
writes paused or route them through verified Spark execution during rollback.
Validate repaired tables and dependent outputs before any cutover.
