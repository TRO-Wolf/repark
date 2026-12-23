# Silver dimensions exposure and recovery

## Scope

The [September inventory](inventory.md) describes a full rebuild. In the two
local script variants reviewed December 20, the writer skips an existing
`dim_dates` table. The local submit and Glue DAGs schedule at 06:00 Eastern.
The EMR variant is manual. All three default `run_dim_creation` to false.
When enabled, dimensions and facts can run in parallel. A successful facts
task or a successful DAG says nothing about which writer created the dimension.

The create path expands a daily date sequence, derives 28 columns using frame
expressions, registers a temporary view and submits Iceberg CTAS IF NOT EXISTS.
The default bounds are 2025-01-01 through 2035-12-31. The input is generated.
Retain the actual arguments and date column, including overrides. A five-date
function test and a source scan cannot settle a historical write.

Two gold models read this table directly. The visit fact joins appointment
dates to the calendar and takes month, year and quarter attributes. The daily
aggregate joins by calendar date and uses the weekday name. A duplicate date
can multiply joined facts even when the row count of the dimension is correct.
Preserve both consumers and their descendants. Check deployed lineage for
additional readers. A passing comparison of the dimension alone clears no
downstream output.

**Historical exposure is unknown.** No deployed attempts, writer identities,
catalog snapshots or consumer history have been established by this review.
Keep affected writes paused or on verified Spark. No automatic repair runs here.

## Reconcile a private export

1. Export the expected attempt IDs independently from the scheduler in time
   order, including retries, skips, manual runs and the creator of the oldest
   reused snapshot. Include missing attempts in the denominator. Retain the
   deployment record and the period boundaries privately. Cross-check catalog
   history for out-of-band writers and interrupted jobs that still committed.
2. For each attempt, preserve its task history and before/after identity.
   Hash the full catalog, table UUID and snapshot ID together. Preserve the
   writer artifact itself, resolved queries, views and frame plans, ANSI
   setting at binding and execution, generated inputs, and downstream read
   snapshots. Review every [incident family](../../task/roadmap/mid-term/cards-2026-12-18/map.md).
   Leave unresolved facts absent. A package version cannot identify the writer.
3. For a creation, have Spark independently read the exact retained Iceberg
   snapshot. Replay the deployed transformation in a separate Spark warehouse
   from trusted original inputs and read its committed table the same way.
   Keep UTC, locale, ANSI and bounds aligned with the original run. Preserve a
   replay record binding both exports to the attempt and the independent
   reference. If that cannot be established, omit the replay proof.
4. Save each Spark readback as an Arrow IPC file with the original schema and
   all rows, using `df.toArrow()` and `pyarrow.ipc.new_file`. The file names
   are `<run>.observed.arrow` and `<run>.replay.arrow` beside the inventory.
   Never copy an export to make the second one. Identical content hashes are
   fine. Keep the exports, manifest and report outside the repository.

Use [the safety environment](../../python/repark-parity/src/repark_parity/safety/map.md).
The following command only reads local files.

```sh
PYTHONPATH=python/repark-parity/src scratch/safety/venv/bin/python \
  -m repark_parity.silver /private/path/inventory.json
```

The inventory is one JSON object. `expected` is a nonempty array of unique run
digests in chronological order. `attempts` is an array of records. This minimal
example deliberately returns unknown for an attempt with missing evidence.

```json
{
  "expected": ["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
  "attempts": []
}
```

| Attempt fields | Private evidence |
|---|---|
| `run`, `history`, `consumers` | SHA-256 of the unique scheduler attempt identity, task history and consumer inventory respectively |
| `action` | `created`, `existing`, `skipped` or `unknown` |
| `before`, `after` | Snapshot identity digests. A creation requires absence before and a unique snapshot after. Reuse requires both identities to match an earlier creation. |
| `writer`, `resolved_sql`, `views`, `frame_plan`, `inputs` | SHA-256 of each retained artifact or resolved record, including explicit evidence for empty lists |
| `ansi`, `start`, `end` | JSON Boolean and inclusive ISO dates for this creation |
| `observed`, `replay`, `replay_proof` | SHA-256 of both IPC files and of the independent replay record |

Every digest uses 64 lowercase hexadecimal digits. The checker verifies the
two IPC file hashes. Evidence references require operator review. It cannot
prove scheduler completeness, infer independence, authenticate attestations
or determine which defect caused a mismatch. It covers the default 29-column
calendar only. Other projections or unresolved settings require manual review.

Exit 0 means every listed output matched. Exit 1 preserves affected or unknown
outputs. Exit 2 rejects an invalid inventory. Unaffected means the scoped
output agreed with the independent reference. A schema or row-bag difference
marks the output affected. Missing context, an invalid reference or an
unverified prior snapshot leaves it unknown. Reuse carries the original finding
forward. Keep private IDs mapped to reports for every affected or unknown run.

## Calendar check

The checker derives all 28 attributes independently for each Gregorian day,
including English labels, ISO week years, month-end clipping and quarter
boundaries. It checks row multiplicities and field order, types and nullability
before accepting the calendar. `calendar_difference` means both exports agree
on a bad value. The engine attribution remains unknown and the output needs
investigation. Track this separately from a difference between engines.

On a disposable local warehouse, both script variants used
`trunc(calendar_date, 'Q')`. All 4,017 dates had a null quarter start, quarter
end and quarter-end flag on both Spark 4.1.2 and the staging wheel. For each
retained snapshot, use Spark to count missing or inconsistent boundaries.
For a complete 2025–2035 calendar there should be 44 quarter ends.

```sql
SELECT count(*) AS days,
       count(quarter_start_date) AS starts,
       count(quarter_end_date) AS ends,
       count(is_quarter_end) AS flags,
       count_if(is_quarter_end) AS quarter_ends,
       count_if(NOT (quarter_start_date <=> trunc(calendar_date, 'QUARTER'))
                OR NOT (quarter_end_date <=>
                    date_sub(add_months(trunc(calendar_date, 'QUARTER'), 3), 1))
                OR NOT (is_quarter_end <=> (calendar_date = quarter_end_date))) AS discrepancies
FROM retained_snapshot
```

Changing the expression cannot repair a retained table that the job skips.
Verify a replacement on a separate destination and keep the original for
diagnosis. A new local Hadoop session must register the exact committed
metadata before checking table existence. A listing by itself can also
include a directory left by an interrupted create. Check readability and the
snapshot identity before retrying. Live catalog behavior needs separate proof.

## Local job rehearsal

The transformation body and table properties matched between the two reviewed
source variants. The rehearsal loaded only that function and its required
constants in isolated processes, with local catalog and namespace bindings.
It used the full 2025–2035 interval, separate disposable Iceberg v2 Hadoop
warehouses, Spark 4.1.2, Iceberg 1.11.0 and the
[staging Linux wheel](https://github.com/TRO-Wolf/repark/actions/runs/50718293951)
with SHA-256 `b3c2abb6235f15c97add40d81622fd6d77c2584c8f6dffb0494c39bab241a9e7`.
This wheel has a known unsafe grouping path. These job-specific results
cannot qualify it for release.

A second series replaced the three quarter truncation units with
`QUARTER` only in the isolated function. Both series included seven UTC
runs with ANSI enabled, a UTC run with ANSI disabled, two America/New_York
runs with opposite ANSI settings and two interrupted RePark executions.
Spark independently loaded the retained snapshots and compared all fields,
calendar coverage, duplicate rows and nulls. Each successful creation had
exactly one append snapshot.

| Check | Original, 12 trials | Corrected, 12 trials |
|---|---:|---:|
| Spark and RePark agree on 4,017 rows and 29 fields | 12 | 12 |
| All independently calculated calendar attributes agree | 0 | 12 |
| All 44 expected quarter ends present | 0 | 12 |
| Sample visit joins and daily totals agree | 12 | 12 |

Eight synthetic visits included a repeated leap day, unmatched keys, a null
and both clock changes. The left join preserved eight inputs and the daily
aggregate had six buckets. The deployed gold models still require replay
on retained inputs. Verify which actually consume the defective attributes.

On the corrected series, the seven like-for-like UTC trials produced the
following medians and maxima. Engine order alternated. Each process was
limited to the same four logical CPUs on a shared host. Spark used two
local execution threads. Times are in seconds.

| Engine | Function median / max | Cold process median / max | Sampled peak RSS median / max |
|---|---:|---:|---:|
| RePark | 0.104 / 0.733 | 0.398 / 1.090 | 247 / 247 MiB |
| Spark | 2.594 / 2.919 | 8.577 / 9.398 | 620 / 789 MiB |

Function time includes the existence check and creation. Cold process time
also includes imports, startup, namespace setup, local integrity checks,
two skip attempts and shutdown. The supervisor sampled summed process-tree
RSS every 50 ms, including the JVM. Shared pages may be counted more than
once and brief peaks may be missed. The independent reader ran separately.
These measurements characterize a small local job on a busy host. They
cannot establish the scheduled elapsed-time or memory budget.

One interruption exited just before CTAS. A fresh process saw no committed
snapshot and created one on retry. A second exited immediately after a
confirmed commit. The next process registered the exact retained metadata,
then skipped the existing table twice without changing any files. A fresh
Spark process also skipped it twice with unchanged files and snapshot ID.
An unregistered local RePark restart in a separate control missed the table
and failed the attempted create without changing its files.

**Cutover remains open.** The operator must confirm the deployed code, data
history, ownership, downstream behavior, budgets and schedule. Repeat both
recovery paths in the approved environment. Run the scheduled shadow week
on separate destinations. The seven back-to-back trials here give no credit
toward that week.

## Recovery and rollback

1. Hold the affected writer, overlapping maintenance and downstream refreshes.
   Retain earlier and later valid snapshots. Inventory readers of every suspect
   snapshot. Escalate gaps in retention or writer identity to the operator.
2. Rebuild into a new sibling table from trusted bounds on Spark. Independently
   check field order, nullability, types, both row-bag differences, calendar
   coverage, date-key uniqueness, leap days and ISO week boundaries. Verify
   joins and totals in separate copies of both gold models in dependency order.
3. Require an independent review of the recovery record and explicit approval
   before redirecting any reader or writer. Retain the old table for evidence.
   Do not roll a table back across intervening writes.
4. On disagreement stop the candidate. Keep the original verified Spark writer
   and last verified reader target, or stay paused if neither is available.
   Re-running create-if-absent against a suspect table cannot repair it.
   Reconcile the actual published snapshot before retrying a failed operation.
   Never revert to an affected RePark build to restore service.
