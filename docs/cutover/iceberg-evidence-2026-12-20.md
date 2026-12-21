# Iceberg qualification review, December 20

**The production label remains withdrawn.** This review concerns the
[staging smoke artifact](https://github.com/TRO-Wolf/repark/actions/runs/50718293951)
from `26433b346cdec20ebb680cc5d89ecf9027ff166d`. It is an unreleased debug build.
The Linux wheel SHA-256 is
`b3c2abb6235f15c97add40d81622fd6d77c2584c8f6dffb0494c39bab241a9e7`.
Thirty newly reproduced alias-chain writes stored incorrect rows on this
artifact. Do not select it as a release candidate.

The [M1 scope](../../ROADMAP.md#m1--qualify-iceberg) covers format-v2 flat
scalar tables through the Spark interface with one writer on Glue and S3 Tables.
The following results were measured locally. Historical decisions from the
[earlier assessment](../artifacts/iceberg-status-2026-11-16.html) are identified
separately. Neither live catalog was accessed.

| Gate | Evidence | Remaining decision or proof |
|---|---|---|
| G1 · Signed-zero comparisons | Local normalization, constant comparison, update and delete regressions ran with the wheel. | Keep signed equality, null-safe equality and metadata deletes in review on the selected artifact. |
| G2 · ListView inner joins | The local join-key suite passed. | Retain the regression on the selected build. |
| G3 · Float keys | Local key tests passed. The matrix includes the 28 float cases. | Preserve the declared flat-key scope. |
| G4 · Release identity | Published 1.5.13 and the integration build share a version string and reproduce the alias-chain defect. | Owner selects a safe artifact. Verify the published bytes. |
| G5 · Failed creates | Six ordinary cases met their expected outcomes locally. A killed create left residue in three separate trials. | Exercise all seven cells and recovery on each real catalog at the release commit. |
| G6 · Flat matrix | 868 distinct local cells. 774 equal, 84 both refused, 10 known empty DML cases with fewer commits. | Run every group on each catalog at the release commit. |
| G7 · Names | C-090 was resolved by citation in C-109 in the previous assessment. | Keep the names sample in the catalog audit. |
| G8 · Workload | Independent local Spark readback matched all 334 Iceberg cases. All 2,176 local classifications were reproduced. | Run the 334 cases per catalog with the selected release. Review every non-equal class against the exact exceptions. |
| G9 · Independent review | The new stored-row defect reopens write safety. | Review the integrated changes and all in-scope S1 findings independently. |
| G10 · Decision | No production claim has been made. | Owner decides on the exact scope after qualification. |

The focused local run passed 672 tests across the four SQL modules for
signed-zero normalization, constants, keys and ListView joins, the signed-zero
update module and both flat matrix cell and control modules. These counts
overlap the facade suite. The local Hadoop runner uses a Glue-shaped set of
test inputs. Its JSONL catalog field is a test parameter and does not prove
that the runner contacted Glue.

## Interrupted create

Three disposable child processes were killed three seconds into the G5
cross-join create after independently confirming the source row count.
All three exited by SIGKILL. In every run Spark listed the name, reported
`tableExists=false` and refused a read with table not found. There were
two files including initial metadata without a current snapshot. A separate
replacement created exactly the expected three pairs, (2, 1), (3, 1) and
(4, 1), verified by Spark. A listing alone cannot distinguish an incomplete
create from an empty committed table. Retain evidence and pause the writer
when catalog, snapshot and readback disagree. The
[G5 scenarios](../../task/wo/ice-v2-flat-aws-label-1/design/g5-cells.md)
specify separate catalog outcomes.

## G8 results

The two ANSI modes contributed 167 Iceberg cases each. There were 220 UTC
cases and 114 America/New_York cases. Spark checked both table slots after
each action. In 262 cases only the first table existed, in 40 both existed,
and in 32 neither existed. All schemas, nulls, row multiplicities and absences
matched. This is independent of what the command itself returned.

| Statement classification | Iceberg | Local functions and casts |
|---|---:|---:|
| Equal | 218 | 1,804 |
| Both refused | 8 | 92 |
| Nullability only | 0 | 208 |
| Wrong value | 72 | 8 |
| Wrong type | 32 | 37 |
| RePark refused a Spark answer | 0 | 25 |
| RePark accepted a Spark refusal | 4 | 2 |
| **Total** | **334** | **2,176** |

Six local value differences involve `show`. Two involve a cast through
`F.expr` where Spark returned positive zero and RePark returned negative zero.
These cases require explicit disposition. A stable classification is evidence
of repeatability. It does not resolve the difference.

## Check private records offline

Run from the repository root in the parity environment with PyArrow.
Keep the private run bundle, input records and original artifact outside Git.
Use the SHA-256 captured by the runner when it installed the artifact.
The annex directory contains the four `annex-*/diff.jsonl` files.

```sh
PYTHONPATH=python/repark-parity/src python -m repark_parity.iceberg_evidence \
  --catalog local --records "$RECORDS" --annex "$ANNEX" \
  --wheel "$WHEEL" --recorded-sha256 "$RUN_WHEEL_SHA256"
```

Check one catalog run at a time. Use `glue` or `s3tables` only for records
from that catalog. The checker verifies the supplied wheel digest and checks
the case identities, settings and independent Spark reference using pinned
fingerprints. The reference reproduced across two local installations.
It compares stored data directly, preserving types and duplicate rows while
ignoring row order. Its output contains counts and classifications only.

Exit 0 means stored equality and unchanged classifications. Exit 1 indicates
a discrepancy, including a changed class that might be an improvement.
Exit 2 indicates malformed, incomplete or mixed evidence, artifact mismatch
or an unexpected reference. Review changed inputs and reference results
before replacing any fingerprint. Never update a fingerprint to hide drift.

This check cannot authenticate provenance, prove a catalog really ran,
or settle command semantics. The operator still needs the original job log,
artifact identity, engine settings, isolated destinations, exceptions and
release commit. Review the [production rubric](../production-grade.md)
and [retained divergences](../../task/wo/ice-v2-flat-aws-label-1/design/kept-divergences.md).
