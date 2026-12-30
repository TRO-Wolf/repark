# Tier-2 live-AWS setup — operator runbook

The `aws-acceptance` workflow (phase-3 PR-6; design `docs/design/python-facade.md` §7.4) runs the
acceptance module against real AWS nightly + on dispatch, merged code only, via OIDC. Sections 1 to 5
are **operator-side, one-time setup**; no agent performs any of it, and no value on this page is
ever committed — variable/secret NAMES only. Sections 6 to 10 describe the legs and when they run.

## 1. GitHub environment — this is the branch gate

Create environment **`aws-acceptance`** (Settings → Environments):

- **Required reviewers**: none is set, as read through the GitHub API on 19 September and again
  on 24 December 2026. So no approval step stands in the credential path: a run mints its
  credentials as soon as it starts. [AGENTS.md](../AGENTS.md#who-decides) says which runs an
  agent may start. A reviewer added here would hold every run, the nightly one included, until
  that reviewer approves it.
- **Deployment branches and tags**: set to **Selected branches and tags** with a single rule
  `main`. This — NOT the in-workflow ref guard and NOT the IAM sub — is what makes "merged code
  only" a platform fact. GitHub's default is *All branches*; leaving it there would let anyone with
  push access dispatch a modified workflow from a topic branch (the `environment:` line, hence the
  OIDC sub, is unchanged), and with no reviewer set nothing else would stop it.

## 2. IAM role (OIDC trust: one environment sub; permissions: create-only tables, scoped object-delete)

**Trust policy.** GitHub sends exactly ONE `sub` claim per run, and because the job sets
`environment: aws-acceptance` the sub is the *environment* form (never the ref form). This repo was
created after 2026-07-15, so it uses GitHub's **immutable subject format** (owner + repo IDs). Use a
single `StringEquals` on the one presented sub:

```json
{
  "Effect": "Allow",
  "Principal": { "Federated": "arn:aws:iam::<ACCOUNT>:oidc-provider/token.actions.githubusercontent.com" },
  "Action": "sts:AssumeRoleWithWebIdentity",
  "Condition": {
    "StringEquals": {
      "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
      "token.actions.githubusercontent.com:sub": "repo:TRO-Wolf@64240326/repark@1325259325:environment:aws-acceptance"
    }
  }
}
```

Do NOT also add the `...:ref:refs/heads/main` form: only one sub is presented, so ANDing two exact
values never matches, and ORing them (a JSON array) is strictly *weaker* — the ref form would let a
job that omits `environment:` (bypassing the environment and its branch policy) assume the role. Branch binding comes
from §1's deployment-branch policy, not from the sub. Confirm the exact sub with
`gh api repos/TRO-Wolf/repark --jq '{id, owner_id: .owner.id}'`, or copy it verbatim from the
`AssumeRoleWithWebIdentity` CloudTrail event of a first (failing) dispatch.

**Permission policy** — least-privilege over the scratch surface only, scoped by explicit
**resource ARN** (never `Resource: "*"`). **Revised by the owner on 2026-10-24** for
[AWS-EPHEMERAL-RUNS-1](../task/roadmap/mid-term/aws-ephemeral-runs-1-card-2026-10-24.md): scratch
**tables** under the `testing_` prefix may now be deleted by the role, in their own statements and
nothing wider; bronze lost a stray `s3:DeleteObject` the same day. Object-delete on the warehouse
scratch prefix is the OD-3 exception (MW-4 compact + expire) and now also the cleanup of a deleted
table's files:

- `s3:GetObject` / `s3:ListBucket` on the **bronze** bucket + prefix the harness reads
  (`REPARK_ACCEPT_BRONZE_BUCKET`) — read-only.
- `s3:PutObject` / `s3:GetObject` / `s3:ListBucket` / **`s3:DeleteObject`** on the **warehouse**
  scratch prefix only (`REPARK_ACCEPT_WAREHOUSE` + the `testing_repark_acceptance/` namespace).
  `s3:DeleteObject` is **OD-3** (2026-08-21, owner-executed 2026-08-23): `expire_snapshots` and
  rewrite procedures remove expired snapshot files. It is not table teardown. Bronze stays
  read-only. Never `Resource: "*"`.
- `glue:CreateDatabase` / `glue:GetDatabase` / `glue:CreateTable` / `glue:GetTable` /
  `glue:UpdateTable` on the scratch database resource ARN only — never the production database.
- `glue:DeleteTable` / `glue:BatchDeleteTable` in a **separate statement** (2026-10-24) on the
  catalog ARN, the scratch database ARN and `…:table/testing_repark_acceptance/testing_*` only:
  Glue needs the catalog and database ARNs beside the table ARN for any table action, and the
  wildcard on the table name is what confines the grant to the harness's prefix. A table created
  without the prefix can never be deleted by the role. **Still no `glue:DeleteDatabase`.**
- `glue:GetDatabases` / `glue:GetTables` — a **separate, catalog-wide, read-only** statement over
  the three ARN forms `arn:aws:glue:<REGION>:<ACCOUNT>:catalog`, `…:database/*` and
  `…:table/*/*`. These two are the plural LIST actions, and unlike everything above them they
  **cannot be scratch-scoped**: catalog registration builds a provider snapshot by enumerating
  every database in the account and then listing each one's tables, so a scope naming only the
  scratch database denies the walk the moment the account holds any other database — which is to
  say, in any populated account. Keep the statement read-only and keep it separate from the write
  statement, so widening the read scope never widens the write scope: creates and updates stay
  scratch-scoped. (The eager enumeration is filed separately as an engine observation; this
  runbook records what the current engine requires and promises no engine change.)
- S3 Tables (the v3 live legs — **OD-3b, owner ruling 2026-08-25: in v1.0; applied by the owner
  2026-08-28**; the first measurement is unit MW-10): one statement on
  the **table** ARN, scratch-scoped by the namespace condition key —
  `s3tables:GetTable`, `s3tables:GetTableMetadataLocation`,
  `s3tables:UpdateTableMetadataLocation`, `s3tables:GetTableData`, `s3tables:PutTableData` on
  `arn:aws:s3tables:<REGION>:<ACCOUNT>:bucket/<TABLE-BUCKET>/table/*` with
  `"Condition": {"StringEquals": {"s3tables:namespace": "testing_repark_acceptance"}}`, plus
  `s3tables:GetTableBucket`, `s3tables:CreateNamespace`, `s3tables:GetNamespace`,
  `s3tables:ListNamespaces` on the bucket ARN without a condition, and `s3tables:CreateTable`,
  `s3tables:ListTables` on the bucket ARN **with** the same namespace condition (both take a
  namespace). **Revised 2026-10-24:** `s3tables:DeleteTable` joins the table-ARN statement under
  the namespace condition, and the earlier over-broad grant of every table action on
  `bucket/<TABLE-BUCKET>/*` without a condition is removed; the maintenance-configuration pair
  (below) sits in the same conditioned table statement. **Still no `s3tables:DeleteNamespace` /
  `DeleteTableBucket`.**
  AWS's published object-API mapping lists `PutObject` + the multipart operations under
  `PutTableData` and names no action for `DeleteObject` on table storage: whether
  `expire_snapshots` can remove files there is measured by the first S3 Tables maintenance
  unit — a denial is a stop, not a design; do not widen pre-emptively.
  Measured result (2026-08-30, [run 33333274383](https://github.com/TRO-Wolf/repark/actions/runs/33333274383) — the owner's first `aws-acceptance` dispatch on merged `main` `afe3b807`): **allow**. `test_mor_merge_compact_expire_against_s3tables` ran green (`4 passed in 145.15s`): the expired CTAS snapshot's files were removed from table storage under this exact policy, the live row set was unchanged, and no denial signature appeared — `s3tables:PutTableData` does authorize the removal; nothing was widened.
  S3 Tables' automatic
  snapshot management (keep 1 / 120 h, then permanent removal of noncurrent objects) fails for
  a whole table that carries any user-defined branch or tag or a `history.expire.*` property —
  the refs leg disables it on its scratch tables or expects that failure.
- **The ICE-READ-PERF bench (§8) needs two more actions, which the role does NOT have today:**
  `s3tables:PutTableMaintenanceConfiguration` and `s3tables:GetTableMaintenanceConfiguration`,
  scoped to the one bench table
  `arn:aws:s3tables:<REGION>:<ACCOUNT>:bucket/<TABLE-BUCKET>/table/*` with the same
  `s3tables:namespace = testing_repark_acceptance` condition (or the bench table's own ARN once
  it exists). The bench disables AWS-managed compaction on its table and reads the setting back
  before it writes a byte, so the file layout stays identical across dispatches (slate R-2 / R-3
  guard). Until the owner grants them, the bench job stops at that step, before any write, and
  its summary names the two actions. The acceptance module does not need them.

**Measured 2026-10-24, resolved the same day.** Metadata-table reads (`.history`, `.metadata_log_entries`, `.snapshots`, `.data_files`, and the `.delete_files` probe whose error line the log cuts off) of existing S3 Tables tables in the first dispatched run (run 40130862019) failed in 72 cells with `s3tables:GetTable` denied on the table wildcard ARN of the table bucket; writes, the cleanup deletes and Spark's reads were not denied. The request RePark's metadata-table path issues does not satisfy the namespace condition above (its exact shape is unmeasured and is the subject of the candidate card S3T-METADATA-TABLE-GETTABLE-1). The interim remedy is `s3tables:GetTable` on `bucket/<name>/table/*` without the namespace condition, every mutating action keeping it (ledger C-032). The owner then added that separate statement, granting `s3tables:GetTable` on the table resources of the table bucket with no namespace condition, while every mutating S3 Tables action keeps the namespace condition. Run 40143628929 (main `0b09276f`, 2026-10-24) then ran under it with no access denial in any leg, every cross-read EQUAL and no failed test. The self-contained shape held: each leg's cleanup exited 0 after deleting its own prefix, and the backstop selected 0 tables.

**The teardown property after 2026-10-24.** The role can delete Glue tables named `testing_*` in
the scratch database, S3 Tables tables in the scratch namespace, and objects under the warehouse
scratch prefix, and nothing else: not the database, not the namespace, not the table bucket, not
bronze. The deletes are the cleanup script wired into `aws-acceptance.yml` by
AWS-EPHEMERAL-RUNS-1 (each leg job deletes only its own `testing_r<run_id>a<attempt>_<leg>_…` prefix, and an
age-bounded backstop deletes older run prefixes) and, since the CI speed program's packet 1 (2026-12-07), the
flat-matrix harness's drop of each cell's catalog entries after the cell is graded, through the same script's
`drop_run_tables`, which takes only names of the job's own run prefix. That drop leaves a Glue table's objects in
place; the leg's cleanup lists every object under the run prefix and removes them, with or without an entry. A
compromised job could drop scratch tables under the prefix and could not touch anything production reads.

## 3. Scratch expiry

**Before AWS-EPHEMERAL-RUNS-1 landed (PR #1180, 2026-10-24):** the by-hand prune. The scratch namespaces reached 2288 Glue
and 1748 S3 Tables tables by 2026-10-24 because every leg left its tables behind and the dbt gold
leg creates a UUID-named family per run; the first streamed cross-read nightly made the cost
visible (ledger C-066). The owner prunes through their own IAM user with a dry-run-first script
kept outside this repository; no CI step and no agent performs that first sweep.

**Pruned 2026-10-25.** The owner ran the one-time prune as their own IAM user, with the dry-run-first script, between about 11:15 and 11:40 UTC. Before it, the scratch namespace held 2,288 Glue tables and 1,748 S3 Tables tables, and the scratch warehouse prefix held 20,755 objects at the first count during the run. After it, one Glue table and one S3 Tables table in the table bucket remained, both `ice_read_perf_bench`, the ICE-READ-PERF bench table: its name does not start with `testing_`, so the script's prefix guard kept it by design. The script also left 843 objects in 41 directories named `u12s3path_<12 hex chars>` under the scratch warehouse prefix. These were the U-12 S3 path-write objects of the nightlies that ran before AWS-EPHEMERAL-RUNS-1 (PR #1180, merged 2026-10-24). The path write then named each directory `u12s3path_<uuid>`, with no run, attempt or leg in the name, so no per-run prefix could select those objects, and they carried no catalog entry. The orchestrator removed the legacy `u12s3path_<uuid>` prefixes by hand the same day on the owner's word. Since #1180 the path write names its objects `u12s3path_r<run_id>a<attempt>_<leg>_<uuid>`, and each leg's cleanup removes them; no such object remained after the prune, which confirms that the leg cleanup covers the new naming. 801 objects remain under the scratch warehouse prefix, all of them the bench table's. The cross-read walk's listing cost over the namespace stays open (ledger C-018) until the next nightly measures the walk over the pruned namespace.

**After it lands:** each run deletes its own prefix at exit with `if: always()`, and a backstop
removes prefixes older than 24 h at the start of the next run. An S3 lifecycle rule on the
warehouse scratch prefix, if one is set, is kept consistent with that 24 h window so no catalog
entry outlives its files. The ICE-READ-PERF bench table is excluded from every sweep.

**Run-owned cleanup (AWS-EPHEMERAL-RUNS-1, 2026-10-24, wired into `aws-acceptance.yml`).**
Each job owns one run, attempt and leg, `REPARK_ACCEPT_RUN_ID` (the run id), `REPARK_ACCEPT_RUN_ATTEMPT` (a re-run's attempt number) and `REPARK_ACCEPT_LEG` (`acc` for
`acceptance-dbt`, `u`, `x`), and names its tables `testing_r<run_id>a<attempt>_<leg>_…`; the job's cross-read lists only that
prefix. `scripts/aws_acceptance_cleanup.py` is the cleanup step: each leg job runs it last, with `if: always()`, as
`--run-prefix testing_r<run_id>a<attempt>_<leg>_ --execute` (its tables, every object one listing finds under the prefix, plus its `u12s3path_r<run_id>a<attempt>_<leg>_` S3 path-write
objects), and the `backstop` job runs `--older-than-hours 24 --execute` after all three (old tables, then the objects no entry claims of run prefixes wholly older than 24 h). It takes only names of that
shape (the ICE-READ-PERF bench table and legacy `testing_*` tables are excluded by shape), removes objects only strictly below the
warehouse scratch prefix, and relies on the scoped delete grant of §2, which the owner has applied. Each
job installs `boto3` at one exact version before it mints credentials; no lock file carries it.

**The backstop's sweep of unclaimed objects (2026-12-07).** It only reports, per run prefix, the count, the
bytes and the oldest and newest object time, and deletes nothing, unless the variable
`AWS_ACCEPTANCE_ORPHAN_SWEEP` (repository or `aws-acceptance` environment scope) is `delete`. Unset, the
default, means `report`; read the first nightly's report before setting it. In `delete` mode the sweep deletes
nothing and fails its step when it finds more than 25,000 objects (the script's `--orphan-limit`): one full
Glue flat-matrix run whose cleanup never ran leaves about 1,516 tables × 9 objects (the 2026-10-25 prune
counted 20,755 objects for 2,288 tables), about 13,600 objects, so the limit passes one lost run with headroom
and stops a backlog, which is read in `report` mode first. Each cleanup step runs whatever the others did; a
step that stops prints `left all:` and the job exits 1. `REPARK_ACCEPT_WAREHOUSE` must be `s3://<bucket>` or
`s3://<bucket>/<prefix>` with no query, fragment, blank or empty, `.` or `..` segment; anything else is refused
before a client exists. A bucket-root warehouse is allowed: the deletes stay under
`<warehouse>/testing_repark_acceptance/`.

## 4. Variables + secrets — prefer the environment scope

Both scopes work and **the names are identical either way**, so nothing in the workflow changes
with the choice. Prefer **environment-scoped** values (Settings → Environments → `aws-acceptance`)
over repository-level ones: an environment secret is readable only by a job that declares
`environment: aws-acceptance`, and such a job has already passed §1's `main`-only
deployment-branch rule. Repository-level values are readable by any job in any
workflow on any branch, which puts them one workflow edit away from a topic-branch read. The
gating you configured in §1 is worth more when the values sit behind it.

**Variables** (environment → Variables, or Settings → Secrets and variables → Actions → Variables)
— none account-identifying, so plain variables are fine:
`AWS_ACCEPTANCE_REGION` (**= the table bucket's region**, e.g. `us-east-2`),
`REPARK_ACCEPT_DS`, `REPARK_ACCEPT_ENTITY`, `REPARK_ACCEPT_ID_COL`,
`REPARK_ACCEPT_BRONZE_BUCKET` (a bucket **you own** — the committed default is a synthetic
placeholder the harness refuses to sign requests against), `REPARK_ACCEPT_WAREHOUSE` (likewise,
e.g. `s3://<your-warehouse>/`).

**Secrets** — account-identifying, so masked: `AWS_ACCEPTANCE_ROLE_ARN` (the role ARN embeds the
account id), `TABLE_BUCKET_ARN` (absent ⇒ the S3 Tables leg SKIPs, exactly as the test module
behaves locally).

## 5. First-run acceptance

**Pre-check the scratch namespace before the first dispatch.** If `testing_repark_acceptance`
already exists in Glue from earlier hand testing, it carries the `LocationUri` it was created with
— and the harness's create is *idempotent*, so it adopts the existing database silently rather
than failing. Every table write then lands under the OLD warehouse, and the only thing standing
between you and writes outside the prefix you scoped in §2 is that scratch-scoped IAM (Glue
writes and OD-3 `s3:DeleteObject` stay on that prefix; bronze is read-only). A denial is a
stop, not a design. Check first, with owner credentials:

```bash
aws glue get-database --name testing_repark_acceptance   # inspect LocationUri
aws glue get-tables    --database-name testing_repark_acceptance   # expect only testing_* names
```

Read the `LocationUri`: it must be the `REPARK_ACCEPT_WAREHOUSE` prefix you configured in §4
(`s3://<your-warehouse>/…`), not an older one. If it is stale — or `get-tables` shows anything
that is not a `testing_*` scratch table — delete the database with **owner** credentials before
the first dispatch, never from CI (the role has no `glue:DeleteTable` /
`glue:DeleteDatabase`, by design — §2):

```bash
aws glue delete-database --name testing_repark_acceptance
```

If `get-database` returns `EntityNotFoundException`, there is no stale state and nothing to do.

Runner behaviour (OIDC exchange, environment gating, cron) cannot be proven locally. After setup,
trigger one `workflow_dispatch` and confirm: the environment admits the run from `main`; the role assumes;
the module runs green (or the S3 Tables leg skips if `TABLE_BUCKET_ARN` is unset). That dispatch is
the acceptance step the design's §11 assigns to the operator. The parity-live workflow's first
dispatch is its own separate acceptance step (no AWS involved there). Whether that dispatch has
happened, and how it went, is current state: it is recorded in [../STATUS.md](../STATUS.md), never
restated here.

## 6. The legs this workflow runs

One row per test in `python/repark/tests/parity/test_aws_acceptance.py`. Whether a leg has run, and how
it went, is current state and lives in [../STATUS.md](../STATUS.md) — never here.

| Leg | Catalog | Extra gate | What the run answers |
|---|---|---|---|
| `test_process_silver_acceptance_against_glue` | Glue | — | the source publish path: bronze `s3a` read → dedup → CTAS-or-MERGE → an idempotent second MERGE |
| `test_process_silver_acceptance_against_s3tables` | S3 Tables | `TABLE_BUCKET_ARN` | the same publish path against a table bucket (namespace carries no `location`) |
| `test_mor_merge_compact_expire_against_glue` | Glue | — | MW-4: v2 merge-on-read MERGEs → `rewrite_position_delete_files` + `rewrite_data_files` + `expire_snapshots`, rows unchanged, the CTAS snapshot gone |
| `test_mor_merge_compact_expire_against_s3tables` | S3 Tables | `TABLE_BUCKET_ARN` | MW-10 / OD-3b: whether `s3tables:PutTableData` authorizes expire's file removal on table storage |
| `test_v3_dv_dml_maintenance_against_glue` | Glue | — | LIVE-v3, answered 2026-09-02: Glue reproduces the local v3 numbers exactly — opt-in v3 MoR CTAS partitioned by identity `part`, 1 Puffin DV after the row `DELETE`, 2 after the `MERGE`, `rewrite_data_files` 12/2/2 leaving 0 DVs, `expire_snapshots` 14 → 1, then `register_table` of the final metadata location on a second session |
| `test_v3_dv_dml_maintenance_against_s3tables` | S3 Tables | `TABLE_BUCKET_ARN` | LIVE-v3 / `S3T-V3-1`, answered 2026-09-02: S3 Tables accepts `format-version = 3` at CREATE, so the leg runs the accepted branch — the same assertions with service-commit counts relaxed; the refusal branch (no table left behind, masked refusal text recorded, leg passes) stays wired and unused. `register_table` is not attempted (`S3T-1` / fork R126) |
| `test_create_or_replace_twice_against_glue` | Glue | — | ICE-GOLD-TWICE-1 (2026-09-14): a `testing_replace2_<uuid>` table — plain CTAS seed (3 rows), then `CREATE OR REPLACE TABLE … AS` twice (4 rows, then 5); rows equal the last SELECT, `id: int32`/`name: string`, `.snapshots` grows exactly one `append` per replace, and every earlier snapshot id is still present after each replace (history retained, not truncated). This is the live cell of the F-GLUE-REPLACE-1 publish path (RP-20, fork `edc38c6a`) |
| `test_create_or_replace_twice_against_s3tables` | S3 Tables | `TABLE_BUCKET_ARN` | the Glue leg's twin on a table bucket (namespace without `location`); only the absolute snapshot counts are relaxed for the service's own commits — rows, types, `append` ops on the three current ids, and the history-retention check are identical, so a truncated replace still fails even when the service adds a snapshot |
| `test_u12_s3_path_write_against_scratch_prefix` | none (loose objects) | — | U12 round 1 (2026-09-28): `df.write.mode(m)` for every save mode lands direct parts plus a last `_SUCCESS` under a `u12-path-write-<uuid>` scratch prefix, and `overwrite` replaces the prefix. Writes ride the same store the read side registers, so the `s3a` endpoint keys (`fs.s3a.endpoint`, `fs.s3a.path.style.access`, `fs.s3a.connection.ssl.enabled`, spark and repark spellings) resolve on both doors; absent keys change nothing |

The two v3 legs need **no new IAM action and no new workflow variable**: they create and update
tables in the same scratch namespace, write and remove objects under the same warehouse scratch
prefix, and read metadata the role can already read. The Glue leg's `register_table` creates one
extra scratch table per run (`…_adopted`) under `glue:CreateTable`, which never-teardown already
allows.

The two replace legs need nothing new either: `CREATE OR REPLACE TABLE … AS` publishes through
`glue:UpdateTable` / `s3tables:UpdateTableMetadataLocation`, both already granted on the scratch
resources.

## 7. The dbt gold module

A second pytest step runs `python/dbt-repark/tests/test_aws_acceptance_gold.py`
(`test_gold_stage_on_glue`, ICE-GOLD-TWICE-1) **after** the silver module, on the same
`REPARK_AWS_ACCEPTANCE=1` gate and the same env block. The step installs nothing at run time —
the `sync + build native module` step already installs the Makefile `DBT_PINS`
(`dbt-core==1.9.11`, `dbt-spark==1.9.3`) before credentials are minted. The test builds a dbt
project on a per-run `testing_r<run_id>a<attempt>_acc_dbt1_<uuid8>` stem in the scratch namespace, runs `dbt run`, checks
the S6 fact and aggregate rows, records each gold model's snapshot count, runs `dbt run` a second
time — the in-place `create or replace` publish must leave the same rows and grow each model's
history by exactly one snapshot — then `dbt test` (ten blocks). It needs no new IAM action and no
new variable: `glue:UpdateTable` and the warehouse scratch prefix are already granted, and it
drops nothing.

## 8. The ICE-READ-PERF bench leg (dispatch-only)

The read-performance slate's AWS bed (task/roadmap/mid-term/ice-read-perf-slate-2026-09-18.md,
unit 0 and ruling R-3) runs as a second job of the same workflow, `ice-read-perf-bench`. It runs
**only** on a manual dispatch that asks for it, never on the nightly schedule. The nightly (and a
plain dispatch, whose `leg` defaults to `acceptance`) runs only the `build`, `acceptance-dbt`, `integrity-u`, `integrity-x` and `backstop` jobs (AWS-EPHEMERAL-RUNS-1, 2026-10-24; formerly one `live-aws` job).
A dispatch with `published_version` (a release qualification, owner decision 3a of 2026-12-07) runs
`fetch-published` in place of `build`: the legs install that version's wheel from PyPI, and the job
refuses any version other than the workspace version of the dispatched commit. The dispatch must also give
`published_sha256`, the SHA-256 of that version's manylinux x86_64 wheel (read from the index's JSON,
`https://pypi.org/pypi/repark/<version>/json`, `urls[].digests.sha256` of that file, and checked against the
wheel artifact of the release run); without it the job stops before any download. The job accepts the file
only if its hash, its METADATA `Name` (`repark`) and `Version`, and its Python, ABI and platform tags match,
and writes the file name and hash to the job summary.

```bash
gh workflow run aws-acceptance.yml -f leg=ice-read-perf-bench -f purpose=<unit, e.g. ice-read-perf-0-baseline>
```

**No approval step holds this dispatch** (§1): the job declares the same environment, whose
branch policy admits `main` only, and it mints credentials as soon as it starts. The leg is not
part of the acceptance set (§10), so the owner decides each dispatch of it
([AGENTS.md](../AGENTS.md#who-decides)). Check the ref and the commit before dispatching.

What the job does, in order (the same pinned actions as the build and leg jobs, the same ref guard,
`persist-credentials: false`, `id-token: write` scoped to the job):

1. Checkout, the Rust toolchain and the cache, then `cargo bench -p repark-spark --bench
   ice_read_perf --no-run`: the bench is built **before** any credential exists.
2. It refuses an unset or placeholder `REPARK_ACCEPT_WAREHOUSE` and an unset `TABLE_BUCKET_ARN`
   before signing any request. Both legs are required, and neither is skipped.
3. It mints the credentials (session name `repark-ice-read-perf-bench`, account id masked).
4. **S3 Tables.** `setup --phase create` on `testing_repark_acceptance.ice_read_perf_bench`
   (idempotent: the namespace without a location, the empty table with the bed schema, or a
   report that it exists). Then `put-table-maintenance-configuration --type icebergCompaction`
   with status `disabled`, and `get-table-maintenance-configuration`. The job fails before any
   write unless compaction reads `disabled`. Then `setup --phase write`: it writes the 200 files
   only into an empty table, skips a table that already holds exactly the bed, and fails loud on
   any other state.
5. **Glue.** The same `create` / `write` on `ice_read_perf_bench` in the Glue scratch namespace
   `testing_repark_acceptance` (the namespace at `<REPARK_ACCEPT_WAREHOUSE>/testing_repark_acceptance`,
   verified as §5 requires). Glue's compaction optimizer is off unless someone enables it on the
   table. The job makes no optimizer call and says so in its summary.
6. For each catalog, `run --mode cold`, `warm`, `concurrent`, `concurrent-cold` with `--repeat 1
   --out <json>` (`BENCH_REPEAT`).
7. The job summary gets one line per run with the bytes it read (`run_io_total.bytes` of the
   run's JSON: every request of every session the run opened) and the dispatch total. The eight
   JSONs upload as the `ice-read-perf-bench` artifact (30 days).

**R-3 on every step.** Every `setup` phase ends with the table-size check, and every `run` makes
it before its first scan. Above 3 × 1024³ bytes the bench prints `R3-SIZE-FLAG …`, appends it to
the job summary and exits 3. No step sets `continue-on-error`, so the job fails at once. Raising
the limit is an owner decision, never an option. The one Slack note to the owner that the slate asks
for is sent by whoever dispatched the run, on reading the failed job's summary.

**Cost.** The slate's R-3 estimate was about 12 GB read per dispatch, so about $1 of data transfer
out at about $0.09/GB, plus cents of requests and about $0.05 per table-month of storage, and
$5–10 for six dispatches (cap $25). From the 20-file local smoke scaled to 200 files (see the unit
ledger), one pass of Q1–Q7 reads about 2.7 GB and one round of the four concurrent queries about
2.4 GB. The job runs every mode at `BENCH_REPEAT` = `"1"` (ruling Q-24a-1, 2026-09-19): cold one
pass, warm two (one warm-up), concurrent two rounds (one warm-up), concurrent-cold one round, so
**about 31 GB per dispatch, about $2.8** before AWS's 100 GB/month free transfer tier, and about
$17 for six dispatches before the free tier (about $8 after it), inside the $25 cap. At `"3"` a
dispatch would read about 70 GB and six would pass the cap, so raising `BENCH_REPEAT` is an owner
decision. The writes (two tables of about 1.4 GB each, written once) are inbound and free. The
summary's dispatch total is the measured figure to check against this estimate.

**The scratch lifecycle rule (§3) and the Glue bench table.** The Glue bench table's files live
under the warehouse scratch prefix (`<REPARK_ACCEPT_WAREHOUSE>/testing_repark_acceptance/ice_read_perf_bench/`).
The slate reuses that table from the baseline through the re-measure gate, which is weeks. A
14-day expiry rule over the whole scratch prefix would delete its data files under a live
table. The next dispatch would then find the table "exact" by metadata, skip the write, and fail
its first scan. Before the baseline dispatch the owner either scopes the lifecycle rule away from
that one table prefix or accepts that such a failure means dropping the table and writing it
again. The S3 Tables table is not under that rule; its storage is the table bucket.

**A wedged bench table.** If a `write` phase dies part-way (a network error at file 57 of 200),
the next dispatch refuses the table (neither empty nor exact). The role cannot drop tables, by
design (§2). The owner drops it with owner credentials (`aws s3tables delete-table …` /
`aws glue delete-table …`) and dispatches again. The slate drops both bench tables when its
re-measure gate closes. That too is an owner action.

**The `baseline` input (the before half of a pair on one head).** The dispatch takes
`-f baseline=true` (default `false`). When true, all eight `run --mode` invocations carry
`--baseline`: every session they open runs with page-index row selection off and no shared
caches, and each JSON carries `"baseline": true` with its `baseline_switches` while the job
summary names `baseline=true` beside the purpose. Dispatch the pair on the same head — once
without the input, once with it — and compare the two artifacts. What the baseline cannot
switch off (the timestamp predicate pushdown, the `count(*)` fold) stays on; see the
`ice-bench-baseline-1` ledger for what the number means.

## 9. The stand-in-assumptions leg (dispatch only)

The facade suite runs the Iceberg matrix on a local stand-in for Glue and S3 Tables
([design](design/catalog-stand-in-2026-12-22.md)). Seven of its assumptions have no source in the repository
or the pinned service models. This leg asks AWS about each of them once. It runs only when a dispatch from
`main` asks for it, never on the schedule:

```bash
gh workflow run aws-acceptance.yml --ref main -f leg=stand-in-assumptions
```

The job `stand-in-assumptions` is built like the other legs: the `aws-acceptance` environment, the same OIDC
role, the ref guard, the wheel of `build` or of `fetch-published` (`published_version` works as for the other
legs), the run prefix `testing_r<run_id>a<attempt>_si_`, and the leg cleanup with `if: always()` on `main`.
Its concurrency group, `aws-acceptance-stand-in-assumptions`, is its own. It starts no Spark. The nightly
backstop removes what an old run of the leg left, as for every leg.

| Cell | Catalog | Steps | What it records |
|---|---|---|---|
| `names` | S3 Tables | `CREATE TABLE` through the Spark door for ten names: a control, a capital, a hyphen, a space, a dot, a leading underscore, a leading digit, a trailing underscore, 255 bytes and 256 bytes. For a name that then exists: `SHOW TABLES`, a one-row `INSERT`, `SELECT`, `DROP TABLE` | per name: the create, the name `SHOW TABLES` gives, the read and the drop |
| `drop` | S3 Tables | create, insert one row, read the location and the current metadata file, `DROP TABLE` without `PURGE`, `SELECT` the dropped name, read the old metadata file by its path, create the same name again, drop it | the answers after the drop, and whether the second table has the first one's location |
| `capitals` | Glue | `CREATE TABLE` of `<prefix>capitals_Mixed`, `SHOW TABLES`, then `SELECT`, `DESCRIBE` and `DROP TABLE` with the name as written and in lower case | each answer. A table still listed after both drops is dropped by the listed name |

The S3 Tables model in the AWS CLI's botocore (2.27.35) gives a table name 1 to 255 characters of
`[0-9a-z_]*`. The documentation of the pinned Rust crate states neither. The 255-byte name sits at that limit.
The model's pattern allows a leading underscore, the stand-in refuses one.

**The four cells of 24 December.** `versions` (Glue) and `tokens` (S3 Tables) each create `<prefix>versions` or
`<prefix>tokens` through the Spark door, insert two rows, drop the table, create it again under the same name,
insert one row and drop it. After each create and insert the cell reads the table's `VersionId` or `versionToken` with one
`GetTable` of that table, which the test sends itself from the job's credentials (`_signed_get_table.py`, signed
by the standard-library signer of `_acceptance_sigv4.py` and checked offline to sign as botocore 1.43.118 does).
The read follows no redirect: a 3xx is recorded as the service's answer, `HTTP 307` for example, and no header
goes to another host. The read is sent again, signed afresh with a new date after a pause of 1, 2 and then 4
seconds, up to four attempts, when the connection drops, 20 seconds pass without an answer, TLS or the host name
fails, the body is no JSON object, the status is 5xx or 429, the error is `ThrottlingException` or
`TooManyRequestsException`, or the table is not found directly after its create. When the attempts are spent,
when the answer is another refusal, or when a Glue answer has no `VersionId`, the read is *not learned*: its
record says what happened (`no answer came: a timeout`, `ThrottlingException`, `no VersionId`, …) and how many
attempts it took, and the cell goes on. A Glue id is recorded as it is while it is a number of at most nine
digits; any other id and every token is recorded only as `id <n>` or `token <n>`, where n is the place, 1 to 5,
of the read that first saw it. Their last record says whether the second table starts at the first one's id and
shares an id with it, or whether the tokens of each table are distinct and the second shares one with the
first. A fact that needs a value the cell did not learn stays open, and the answer starts with `not learned:`
and its name. `refused`
and `absent` (S3 Tables) each register a catalog of their own at the real table bucket ARN with only the bucket
name changed: the real name cut to fit, then `-absent-` and the run id, still 3 to 63 characters of `[0-9a-z-]` as
the model asks. `refused` lists its namespaces. `absent` looks up the scratch namespace in it, then registers a
catalog at `not-an-arn` and uses it. The two create nothing. Each of their records says who answered: the service
(its error name and masked text), RePark before any request, or no one. The summary row says whether AWS answered
`refused` or `absent` for the changed bucket, whose name is masked whole like the real one.

**A cell observes.** Each step writes one JSON line: the statement, whether it succeeded, and for a refusal
the error's type, condition, service error name and masked text. `answered_by` says who answered: `service`,
`repark` before any request, `nobody` for a RePark statement that failed before a request left the runner,
and for the test's own reads `no answer` or `not sent`. A refusal, also one by the role's policy, is recorded
and the cell goes on. The test fails only when a cell stopped before its end, when a table it made is still
listed at its end, when no RePark statement of a cell reached the service (the test's own reads do not count),
or when a step that is not meant to be refused failed before a request left the runner, such as on a stopped
session. A read that is not learned fails nothing. The module overrides the facade's
autouse fixture `_isolate_active_session` with one that does nothing, as the flat-matrix and CTAS-failure modules
do, so the session of the leg lives across its cells; without it the dispatch of 24 December ended red in 0.64
seconds and asked AWS nothing. The records upload as `stand-in-assumptions-records-<run_id>-<attempt>`. The job
summary gets one row per assumption: what the stand-in answers, what AWS answered, and whether they are the
same (`yes`, `no`, or `not learned` when a step was not learned on AWS and every learned one agrees), then every
step that differs. The row of a cell with a read not learned starts with `not learned:` and the facts it could
not learn, or the reads when every fact was learned. The first line says whether AWS differed and names the
cells not learned on AWS. A difference leaves the job green: finding one is the purpose of the leg, and the
follow-up corrects the stand-in.

After its last drop a cell lists the run's tables, drops any it still finds and lists once more. Whether Glue
or S3 Tables still lists a table directly after its drop is unmeasured. A cell that finds one at that last
listing is red with `could not remove` and the table's masked name, and that red is recorded as such: the cells
neither wait nor list again for it.

**What a record holds is masked.** Every text passes the shared masker of
`test_aws_acceptance_stale_append.py` and the leg's own, `_stand_in_masks.py`: ARNs of every partition, also with
their colons encoded once or more (`%3A`, `%253A`, …) or JSON-escaped; an account number, twelve digits next to
anything but a digit, and `dddd-dddd-dddd`; access key ids; the value after `x-amz-security-token`, after a
session-token key and after a secret-key key; a base64 run of 100 characters or more with a digit, an upper-case
and a lower-case letter; the job's own `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` of 16
characters or more; the real bucket name, the changed one and the real one as cut, in any case and after an
encoded slash; and a role, user or session name once an ARN in an earlier text of the run named it. A refusal
keeps its first line, a notice is masked whole. `test_stand_in_assumptions_masks.py` holds the 24 inputs of the
review of 24 December and 24 more; every value with the shape of a credential is built at run time. The
signer's `Credentials` keeps its secret and its token out of its `repr`.

The stand-in's side is
[stand_in_assumptions.json](../python/repark/tests/parity/stand_in_assumptions.json).
`test_stand_in_assumptions_local.py` runs the same seven cell functions on the stand-in on every pull request
and compares the records and the requests of each cell with it. `test_stand_in_assumptions_entry.py` runs the
module's own entry, the job's command line with the job's variable names, made-up values and `AWS_ENDPOINT_URL`
at the stand-in, under the facade's `conftest.py`. `test_stand_in_assumptions_reads.py` runs the version reads
against a stand-in that drops, delays, throttles, redirects or answers without the field.

These tests, the entry and every other test that reaches the stand-in through `offline()` set `REPARK_CONFIG`
to the empty string, which switches off RePark's search for a `repark.toml`
([discovery.rs](../crates/repark-core/src/config_file/discovery.rs)): a developer's file, named by
`REPARK_CONFIG`, in the working directory or in `~/.config/repark/`, names no catalog in them. A test of each
places such a file with a catalog at a second loopback address that records every request it gets.

After a deliberate change, write the stand-in's side again:

```bash
PYTHONPATH=python/repark/tests:python/repark/tests/parity \
  python python/repark/tests/parity/test_stand_in_assumptions_local.py <scratch directory>
```

**No listing of a table bucket.** The `drop` cell reads the metadata file with
`spark.read.format("iceberg").load(<file>)`, which sends `GetObject` only. A JSON read of a missing object
lists the prefix instead, which a table bucket refuses. The path read uses the session's `fs.s3a.*`
settings, and the default credentials and endpoint where the session sets none; in the job these are the
role's and the region's. A read before the drop is the control.

**Every table the leg can make is in the cleanup.** Each name carries the run prefix; `versions` and `tokens`
add `<prefix>versions` and `<prefix>tokens`, and `refused` and `absent` make none. Two shapes needed the
cleanup script to learn them:

- A name that tests a leading underscore or digit puts that character before the prefix. `run_prefix_of`
  takes one leading `_` or digit before an `_si_` prefix, and before no other leg's.
- Glue folds `<prefix>capitals_Mixed` to lower case, and RePark keeps the case in the table's directory. An
  entry whose location leaf equals its name in lower case, with the same run prefix in both, is in its own
  directory. A leaf such as `Testing_…` stays an anomaly.

`test_stand_in_assumptions_cleanup.py` runs the cleanup's `main` with stub clients over every name the leg
can make, as written and in lower case, once as the leg cleanup and once as the backstop. It checks that
every one goes and that nothing of another run or leg does.

**No IAM change.** The leg creates and drops only its own tables in the scratch namespace, the scratch
database and the table bucket. It creates, changes and deletes no namespace, database, bucket or policy.
The requests below come from the cells, the client code and the stand-in's record of what each cell sent.
"Yes" means a statement of §2 grants the action and run 40143628929 (§2) had no denial in any leg.

| Sent by | Service | Actions | Allowed by the policy of §2 |
|---|---|---|---|
| the credential steps | STS | `AssumeRoleWithWebIdentity` | yes, the trust policy |
| the session's start | Glue | `GetDatabases` | yes, the catalog-wide read statement |
| the session's start | S3 Tables | `ListNamespaces` | yes. A session's start lists no tables since [#1664](design/catalog-requests-2026-12-22.md) |
| the scratch-location guard | Glue | `GetDatabase` | yes |
| `capitals` | Glue | `GetDatabase`, `GetTables`, `CreateTable`, `GetTable`, `DeleteTable` | yes; `DeleteTable` by the statement on `testing_*` tables |
| `capitals` | S3 | `PutObject`, `GetObject` under the warehouse scratch prefix | yes |
| `names`, `drop` | S3 Tables | `GetNamespace`, `ListTables`, `CreateTable`, `GetTable`, `UpdateTableMetadataLocation`, `DeleteTable` | yes |
| `names`, `drop` | table storage | `PutObject` (`s3tables:PutTableData`) and `GetObject` (`s3tables:GetTableData`) of a live table | yes |
| `drop` | table storage | `GetObject` of the metadata file of a dropped table | not known; the answer is an observation |
| `versions` | Glue | `GetDatabase`, `GetTables`, `CreateTable`, `GetTable`, `UpdateTable`, `DeleteTable` | yes; `UpdateTable` by the statement on the scratch database, `DeleteTable` by the one on `testing_*` tables |
| `versions` | S3 | `PutObject`, `GetObject` under the warehouse scratch prefix | yes |
| `tokens` | S3 Tables | `GetNamespace`, `ListTables`, `CreateTable`, `GetTable`, `UpdateTableMetadataLocation`, `DeleteTable` | yes |
| `tokens` | table storage | `PutObject` (`s3tables:PutTableData`) and `GetObject` (`s3tables:GetTableData`) of a live table | yes |
| `refused`, `absent` | S3 Tables | `ListNamespaces`, and for `absent` `GetNamespace`, at the changed bucket; `ListTables` only if `GetNamespace` answers | no: no statement names that bucket. These are the meant refusals |
| `absent` | none | the catalog at `not-an-arn` | RePark refuses it before any request |
| the leg cleanup | Glue | `GetTables`, `BatchDeleteTable` | yes |
| the leg cleanup | S3 | `ListObjectsV2` (`s3:ListBucket`) and `DeleteObjects` (`s3:DeleteObject`) under the warehouse scratch prefix | yes |
| the leg cleanup | S3 Tables | `ListTables`, `DeleteTable` | yes |

The test's own read in `versions` and `tokens` is the `GetTable` of the cell's own table that the rows above
list. A retry repeats that request, at most four attempts for each read, and adds no action.

## 10. The acceptance set after a promotion

[AGENTS.md](../AGENTS.md#who-decides) allows these runs on the new `main` after a promotion,
each once. All runs of one set are on the same commit of `main`: check that `main` has not
moved before each dispatch. Start a dispatch only when the run before it has completed: GitHub
keeps at most one waiting run per concurrency group and cancels it when another arrives. A red
run is reported and not started again.

| Run | How it starts |
|---|---|
| The acceptance module (the nightly's jobs) | the nightly schedule, or `-f leg=acceptance` once if the set cannot wait for it |
| The flat matrix on Glue | `-f leg=flat-matrix -f group=all -f catalog=glue -f parallel=3` |
| The flat matrix on S3 Tables | `-f leg=flat-matrix -f group=all -f catalog=s3tables -f parallel=3` |
| The CTAS failure cells on Glue | `-f leg=ctas-failure -f catalog=glue` |
| The CTAS failure cells on S3 Tables | `-f leg=ctas-failure -f catalog=s3tables` |
| The stale-session append, on Glue and then on S3 Tables | `-f leg=stale-append` |

A dispatch of the set names `--ref main`, the inputs shown and a `purpose`, and no other input.
The stand-in assumptions leg (§9, `-f leg=stand-in-assumptions`) joins the set once, on the first
`main` that holds a new or changed cell of it. The read bench of §8 is not part of the set.
