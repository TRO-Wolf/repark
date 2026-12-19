# RePark status

Updated December 19, 2026 · [Milestones](ROADMAP.md) · [Product goals](PROJECT.md) · [Architecture](ARCHITECTURE.md)

## Current milestone

**M0 is active.** Prevent silent wrong writes. **The format-v2 production label
remains withdrawn.** A local fix, a merge, publication and a production decision
are separate events.

## Now

**Next engineering objective** — verify the integer negation fix in
[#1628](https://github.com/TRO-Wolf/repark/pull/1628) against the integrated
build. Compare unary minus and `negative()` with Spark at the integer limits,
with ANSI on and off. Check stored rows as well as SELECT results. An error
must leave the target unchanged.

**GROUPING SETS on `lane-bravo`.** On December 19 the owner approved temporary
planning errors for [equivalent keys](task/roadmap/mid-term/cards-2026-12-18/grouping-set-equal-keys-1-card-2026-12-18.md)
and [alias collisions](task/roadmap/mid-term/cards-2026-12-18/grouping-set-alias-key-1-card-2026-12-18.md).
The local planner now recognizes a real input `k` beneath `SELECT v AS k`.
The [341-case replay](python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md#local-candidate)
preserved all 137 matches and stopped all 67 wrong reads and 21 wrong writes.
The [regressions](python/repark/tests/writes/test_standard_grouping_keys.py)
cover both ANSI settings. Review, integration and release remain pending.
Avoid both affected forms on published builds. Full Spark support remains open.

## Next

Assess the combined safety candidate. Rerun affected regressions, inspect
generated workload SQL, verify recovery and rollback, and present remaining
risk for a release decision.

## Release state

The stable package line is 1.x. [v1.5.13 on PyPI](https://pypi.org/project/repark/1.5.13/)
published December 19 from `1a56a85b7`. It includes the seven CONT1 containments
in #1625. [Publication run](https://github.com/TRO-Wolf/repark/actions/runs/50475002676)
and [release notes](task/roadmap/mid-term/v1-5-13-release-notes-2026-12-18.md).

**Merged after the release commit** at baseline `5342d268c`, CONT2 (#1630, `092d26357`)
contains four of six additional [S0 families](task/roadmap/mid-term/cards-2026-12-18/map.md).
Those changes are absent from the published wheel. Containment can mean refusal.
Existing data still needs assessment.

## Outcome measures

| Measure | Last evidence and scope | Target or next measurement |
|---|---|---|
| Wrong results on the focused reproduction | Dec 19, both wheels independently. 12/18 different including 8/12 writes. Expanded local candidate 12/12 controls equal, 12/12 affected refused. | Preserve controls and replace refusals with verified Spark answers. |
| Workload replay | `5f46c4e85` candidate, 2,022/2,510 cells equal | Recheck the release revision. Require stored-row equality and classify every other difference. |
| Spark compatibility | Candidate, 9,408/16,645 equal on the [scoreboard](python/repark-parity/src/repark_parity/scoreboard/data/scoreboards/2026-12-13-fa9be10e.md). 1,397 silent ANSI-on differences was a separate Dec 1 count. | Remeasure silent differences on the same corpus before comparing. |
| Iceberg parity | Candidate, 704/710 Spark-answerable cells equal out of 842 [matrix](python/repark-parity/src/repark_parity/icematrix/map.md) cells | Account for every refusal and Spark-unanswerable cell separately. |
| Migrated jobs and performance | No current signed-off job count or matched job budget result recorded here | Confirm the [inventory](docs/cutover/inventory.md), then qualify one scheduled silver job with elapsed time, peak memory and retry evidence. |
| Owned engine | `c620832cf` bound 28,755/40,150 user statements, excluding 30,051 internal scans. Zero of four switch groups serving results. | Measure actual routed statements, equality, fallback and latency separately for each group. |

The broader workload, parity and engine figures are inherited from the [previous assessment](docs/history/delivery-2026-12-18.md).
They have not been rerun on the published wheel or CONT2.

## Active workstreams

Only **Now** is in progress here. Review waits at the next change of evidence or on December 21.

| Waiting work | Who can unblock it and how | Useful work while waiting |
|---|---|---|
| M1 · G8 on Glue and S3 Tables | Owner provides a private scratch role and authorizes the specific live run, or runs it personally on the release commit | Validate the 334-cell selection per catalog and 2,176 local cells offline. No public CI dispatch. |
| M1 · [Label decision](https://github.com/TRO-Wolf/repark/pull/1470) | Release owner selects a candidate. Reconcile all gates, repeat G5/G6/G8 on that release, reassess G9, then seek G10 approval. | Prior 8/10 included G5/G6 on v1.5.11 only. Retain those as historical evidence. |
| M3 · S3-SCALAR and B1c-1 | Engine maintainer resumes when safety work is clear or externally blocked | First rerun all 12 mutations from `790ba6043` on the integrated base. Then challenge the comparator on partitions, empty schemas and type differences. |

<!-- closed-campaigns -->

## Delivered capabilities

Embedded Rust execution through DataFusion, native SQL and DataFrames, the Spark
facade and Iceberg integration are available. Format-v3 core is rated
**HARDENED-NARROW**. Nanosecond columns and struct writes remain **EXPERIMENTAL**.
See the [compatibility registry](docs/spark-sql-iceberg-parity.md) and the
[prior issue inventory](docs/history/delivery-2026-12-18.md#known-correctness-issues).

## Deferred capabilities

[Later milestones](ROADMAP.md) cover production cutover, routing changes, owned
execution, server and distributed operation. The [release plan](task/roadmap/epic-term/release-roadmap-2026-08-29.md)
retains version-specific commitments. [Earlier campaigns](docs/history/map.md)
retain evidence and no longer determine the queue.
