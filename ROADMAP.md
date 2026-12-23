# RePark roadmap

The [product goal](PROJECT.md) is to move real Spark workloads to RePark safely.
The primary measure is **scheduled jobs running successfully on RePark out of the
jobs selected for migration**. A job counts only after its output, recovery and
operating budget have been verified. Keep the job list fixed over a comparison.

[STATUS.md](STATUS.md) names the current objective, evidence, blockers and the
next decision. This page defines when a milestone is earned. Milestones describe
outcomes across releases. The [version plan](task/roadmap/epic-term/release-roadmap-2026-08-29.md#release-lines-one-outcome-each)
preserves the agreed feature commitments. An older card supplies scope and examples.
It cannot move itself to the front of the queue.

## Delivery order

```mermaid
flowchart LR
    safety["M0 · Safe writes"] --> scope["M1 · Iceberg scope"]
    scope --> job["M2 · Migrated job"]
    job -. workload evidence .-> front["M3 · Owned front end"]
    safety --> front
    front --> engine["M4 · Owned execution"]
    job -. new requirements .-> expand["M5 · New workloads"]
    engine -. scale limits .-> expand
```

Solid arrows mark prerequisites for the affected production path. Dotted arrows
show where evidence guides the next investment.

| Milestone | What the operator gains | Exit test |
|---|---|---|
| M0 · Stabilize writes | A safe candidate for known high-severity incidents | Zero known uncontained S0 paths in the candidate. Every reported case and adjacent control has a result. Verify the approved release artifact. |
| M1 · Qualify Iceberg | A precise statement of which AWS tables and operations are safe | All ten gates for the declared scope have acceptable evidence, including a decision on the exact release. |
| M2 · Migrate a workload | One named production job runs end to end without Spark in its migrated stages | All chosen stages pass replay, canary, recovery and budget checks. The operator confirms cutover after a full scheduled cycle. |
| M3 · Own query semantics | The same results through RePark's parser and analyzer | Qualify and switch all four statement groups separately. Report routed statements and fallbacks on the same corpus. |
| M4 · Own execution | The migrated paths run on RePark's execution engine | Required workload and failure tests pass within budget. Remove the bridge and verify the dependency graph and lockfile. |
| M5 · Expand coverage | A new workload, client or scale becomes possible | Accept each capability separately with a named user, reference result, operating limit and failure test. |

M0 protects every milestone. A newly demonstrated unsafe write interrupts work on
the affected path. M1 precedes a production cutover within that scope. M2 replay and
M3 shadow comparisons can run while catalog evidence is pending. M3 qualifies
a family before M4 replaces its execution. M5 follows the dependencies below.
These are decision points, with no implied release dates or permission to deploy.

## M0 · Stabilize writes

1. Reproduce each failure on the shipped wheel and integrated build using the same
   settings and synthetic inputs. Keep the failing example, a nearby supported
   control and an independent reader. Exercise every entry point reaching the defect.
2. Compare results, schema and errors. Read stored rows back and inspect snapshots.
   An approved temporary refusal must name the unsupported form, leave existing
   rows and metadata untouched and create no new table. Count it separately from
   equality. Keep the full correction open.
3. Check affected versions and resolved workload SQL. Document how to detect prior
   damage, where detection is inconclusive and how to recover on disposable data.
   Test the rollback procedure with affected writers paused or routed to Spark. An upgrade cannot repair earlier writes.
4. Require independent review of changed write behavior, required CI and a release
   decision on the integrated revision. Verify the published wheel against the
   regression set before closing the incident. Preserve [release policy](docs/release.md).

## M1 · Qualify Iceberg

Start with ICE-V2-FLAT-AWS-LABEL-1. Scope is format-v2 flat scalar tables, one writer,
Glue and S3 Tables through the Spark interface, including the workload's functions
and casts. Keep v3, nested writes and concurrent writers separately rated.

- Reconcile G1–G10 against the candidate and [production rubric](docs/production-grade.md).
  Bind G5, G6 and G8 to the release commit. Preserve the [agreed exceptions](task/wo/ice-v2-flat-aws-label-1/design/kept-divergences.md).
- G8 covers 334 Iceberg cells **including both ANSI modes** on each catalog and
  2,176 local function and cast cells. Require exact stored rows and fix or explicitly
  name every other difference. Preserve failures and missing runs in the denominator.
- Reassess G9 for new findings. No open in-scope S1 remains. G10 requires the
  owner's label decision. Record the exact scope, artifact and limitations.
  See the [acceptance decisions](task/wo/ice-v2-flat-aws-label-1/design/rulings-2026-12-01.md).

## M2 · Migrate a workload

Start with the [cutover inventory](docs/cutover/inventory.md). Reconfirm the DAG,
selected stages, inputs, schedule, budget and writer before counting any jobs.
A first candidate is silver dimensions, then silver facts. Qualify gold dbt and
maintenance independently. An upstream stage passing leaves downstream stages open.

Replay identical inputs against Spark. Compare row multiplicities, schema, nulls,
error behavior, snapshot effects and downstream checks. Test interrupted writes,
retries and restoration of the previous writer. Run a shadow week on separate
tables. Require every scheduled run to agree and stay within its agreed elapsed
time and memory limits. After operator approval switch one writer at a time.
On a mismatch stop the new writer and follow the tested recovery plan.

## M3 · Own query semantics

Use the [engine design](docs/engine/architecture.md) and [switch tests](docs/engine/build-plan.md#two-gates-for-the-rule-tables).
Measure parsing, binding, bridge output, result equivalence and actual routing
separately. First validate the comparator against deliberately wrong answers,
including duplicate rows, empty schemas, partition loss, timestamp units and decimals.

Switch X1 SELECT, X2 DELETE and UPDATE, X3 MERGE, then X4 INSERT sources. For each
group require a clean shadow comparison, every reachable switch blocker resolved,
explicit fallback counts, unchanged workload performance within measured noise
and a tested return to a safe route. Writes also repeat catalog acceptance.
Owner approval applies to each switch. Reopen M0 on any unsafe result.

## M4 · Own execution

Move lowering and optimization, then physical planning, operators, scans, writes
and commits. Compare with optimization on and off. Prove spill behavior under
memory limits, failure recovery and correct commit ownership. Repeat the migration
workloads against [performance baselines](docs/perf/map.md) on matched hardware.
Hold a switch when a ceiling is exceeded or unmeasured. Account for the native
interfaces before removing the final DataFusion dependency.

## M5 · Expand coverage

| Opportunity | Prerequisite and proof |
|---|---|
| Postgres (1.6), SQL Server and federated reads | A consuming job, source-equal types and values, partitioned read budget and bounded failure behavior. Pull forward only the part required by M2. |
| [Micro-batch CDC](task/roadmap/epic-term/cdc-microbatch-north-star-2026-10-05.md) (1.7) | Durable commits, crash and replay tests with no lost acknowledged data and bounded backlog. |
| Readers, native DataFrames, Trino and dbt (1.8–1.11) | A reference workload per feature and an end-to-end comparison with its source or implementation. |
| Spark Connect (1.12), then Flight SQL (2.0) | Session isolation, cancellation and client compatibility on the shared server core. |
| Multi-writer Iceberg (1.13) and distributed execution | Prove conflict recovery separately. Distribution follows the server core and requires a retry-safe coordinator commit and a workload exceeding one host. |
| ML and broader serving | Revisit with a second production workload and measured demand. |

## Programs beside the milestones

On 22 December 2026 the owner adopted seven programs that run beside the
milestones. The [program slate](briefs/long-horizon-programs-2026-12-22.md) records
their scope, each decision and what is still open. A milestone is still
earned only by its exit test.

| Program | Serves | Ends when |
|---|---|---|
| A · Iceberg in the workspace | M0, M1 | The production label is earned on Iceberg code the project owns, with one storage layer. |
| B · Spark compatibility | M3 | The campaigns are done and the scoreboard's three numbers come from CI. |
| C · The own engine | M3, M4 | Every route runs on RePark's analyzer and execution, and DataFusion is deleted. |
| D · Performance lab | M2, M4 | A nightly record and a gate hold the agreed targets. |
| E · Indicators | M5 | All 158 TA-Lib functions run bit-exact through the engine. |
| F · Extensibility | M5 | Indicators, ML and catalogs ship as extensions on one frozen contract. |
| G · Build and CI | all | A round from push to green is short enough that a large pull request is safe to merge. |

Free seats fill in this order: catalogs and Iceberg, build and CI, the engine's
`SELECT` route, Spark compatibility, indicators. AWS Glue and S3 Tables are the
two primary catalogs and come first on the Iceberg side.

## Keeping the plan current

The person delivering a change updates [status](STATUS.md) when the evidence,
release, blocker or next decision changes. Update this roadmap only when an outcome,
dependency or exit test changes. Changes to accepted scope, production labels,
release commitments and cutovers belong to the project owner. Record those
decisions with the evidence they apply to. See [development](DEVELOPMENT.md#the-ci-surface).
