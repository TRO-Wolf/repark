# Hand-off to the next Frontier orchestrator — Iceberg closeout, 2026-10-23 (~21:00 UTC)

## 1. Where main stands (1aeb1445 and after)

Merged on 2026-10-23, in order: #1154 option D adopted (WRITE-SPINE-1 shape), #1155 release-notes
reconciliation, #1156 two Opus lanes, #1157 pins U/X built, #1159 CI re-run rule, #1160 ns
ruling + FORK-NS-UNIT-FAIL-CLOSED-1 card, #1161 Muse standing verifier, #1158 spill pool 80M +
FAIR-POOL-HANG-1 card, #1162 ledger C-006, #1164 ctutils 0.4.5, #1163 aws-acceptance legs U/X
wired (closed #1070), **#1139 ZONE-SEAM-1 merged (3bc2915a)** after Opus partial round 3 +
Muse rounds 3 and 4, #1166 pins fix round 2, #1168 tokio 1.54.1, #1167 pins fix round 3
(1aeb1445).

**Release state:** v1.5.5 tag re-pointed to 7fb5f6b2 on 2026-10-20 and on PyPI; v1.5.6 in
flight (v2 label Tue 2026-11-10, buffer 11-12; v3 label Tue 11-17, buffer 11-19; both ship in
1.5.6); 1.5.7 holds U-2, the create door (#1048), the R-011 µs lift (#1037/#1038), R-024, ENC-1
items 1 and 5 (#1071).

**ICE-INTEGRITY-PINS-1 (U-9) live legs, after four dispatched runs today** (records:
[wo/ice-integrity-pins-1/live-runs-2026-10-23.md](wo/ice-integrity-pins-1/live-runs-2026-10-23.md);
ledger sections "First/Second/Third/Fourth live run"):

| Leg | Live state |
|---|---|
| X (cross-release 1.5.5 ↔ head) | **PROVEN**, 40/40 on Glue and S3 Tables, v2 and v3 (run 39995251302, ledger C-055) |
| U (unknown commit outcome) | **PROVEN**, 96/96 on Glue and S3 Tables, v2 and v3, three doors (run 40025222296, ledger C-058) |
| U on Glue, gated (history) | runs 1 to 3 failed on the fork's Glue catalog copying the gate `uri` into the FileIO `s3.endpoint`; the gated session names `s3.endpoint` itself since #1170 (C-054) |
| cross-read step (U-10) | **OPEN**: run 4 timed out in Glue RePark row collection and S3 Tables PyArrow metadata-file I/O on tokio 1.53.3; run 3 timed out in `metadata_log_entries` on 1.54.1. No cause is established. The lock restoration follows the experimental sequence; ledger C-060 corrects C-059. |

## 2. In flight at hand-off time (updated after run 4, ~23:00 UTC)

- **PR #1170 merged (2d069e8b); run 4 (40025222296) proved leg U 96/96 and leg X 40/40.** The
  records and diagnostic PR after it carries ledger C-058 through C-060, the notes line, the
  restored 1.54.1 lock and the corrected cross-read watchdog.
- **Do this first:** after the diagnostic PR merges with its review and exact-head CI gates,
  inspect existing runs before dispatching one `aws-acceptance` run on main. Never duplicate a
  watcher or the nightly. The cross-read step samples the Python test process every 120 seconds
  using `py-spy dump --native`, with each dump limited to 30 seconds. Dependency installation
  finishes before credentials are minted. The watchdog is stopped when pytest exits, and the
  step preserves pytest's exit status.
- Compare native samples with both Python traces: Glue row collection and S3 Tables PyArrow
  metadata-file I/O. Capture failure is an explicit warning, not evidence of an unblocked thread.
  These samples cover Python threads with native frames, not every JVM or Tokio worker. Keep
  C-060 OPEN until the actual cross-read outcomes establish closure.
- A JVM interaction is a hypothesis. `_spark_session_for_catalog` starts Spark before
  `_cross_read_namespace`; `adopt_into_spark` is not called by this harness. Any isolation change
  needs a measured reproduction and its own reviewed fix round.
- **Dependabot:** #1169 (cargo group, 15 updates) and #1165 (actions group) are the owner's.
- **Open drafts** (#1048, #1038, #1037, #1014, #1011, #1000, #888, #884, #1071): triaged
  2026-10-20 (artifact 8Y92JiwGkP2EbmZ79eKpqk, PR #1117); leave them.

## 3. The queue, in order (what "next on our plate" is)

The order of record is the 2026-10-20 pathway (artifact Ehx5L4QoQ6nxjCaNj1fvKY,
`docs/artifacts/zone-seam-plan-2026-10-20.html`) as amended by the option D adoption
(`task/wo/write-spine-1/`) and the 2026-10-23 ns ruling. ZONE-SEAM-1 merged today, so the gate
is open for the next Opus unit the moment the usage ruling lifts.

1. **Close the cross-read hang (C-060)** from the nightly's native stack (section 2). U-9's legs are proven.
2. **WRITE-SPINE-1 steps 1 and 3** (open now, before GATE-RETIRE-1; Opus 5.5, grade B, sketch to
   the orchestrator before step 1, hostile verifier + Muse MAX):
   - step 1: shared UDF names in `repark-common` and a **fail-closed kernel lookup** (today the
     nested store's lookup falls back to a plain cast that reads the wall as UTC);
   - step 3: the door matrix generated from the router arms (18 Iceberg write doors, six build
     their own store projection). Card: `task/roadmap/mid-term/write-spine-1-card-2026-10-22.md`;
     evaluation: `task/wo/write-spine-1/crate-boundary-eval-2026-10-22.md`; the order is to be
     written from the card when the sketch is accepted.
3. **GATE-RETIRE-1** (Opus 5.5, one small round): remove the gate arms the seam made
   unreachable. Inputs: ZONE-SEAM-1's records (`task/wo/zone-seam-1/`, ledger
   `task/ledgers/staging/zone-seam-1-ledger.md` C-001..C-029), parity rows R-011 and R-015 (their
   dated status lines name the arms), and the seam PR body. Refuse only what Spark refuses; every
   removed arm must red the ZONE-ORACLE-1 corpus (1,540/90/10/0 on head) if it were needed.
   Status 2026-10-25: concluded, PR #1187: the R-011 arm is retained and the micros hint corrected (GR-9); the arm's retirement folds into WRITE-SPINE-1 step 4.
4. **WRITE-SPINE-1 step 2**: one plan-time conform function reached by the six self-projecting
   doors, naming the seam kernel; carries the zone rule, the ns floor, the ns-leaf refusal and
   the pairing rule as one stage; folds WRITE-NTZ-TO-LTZ-NESTED-1.
5. **U-11 ICE-RESOURCE-BOUND-1**: no card yet; step 0 is the card and the order (clerk grade),
   then the unit.
6. **U-13 + the v2 label PR** (Tue 2026-11-10, buffer 11-12), then **U-4 + ns truth-up + the v3
   core label PR** (Tue 11-17, buffer 11-19); v1.5.6 ships both. Notes draft:
   `task/roadmap/mid-term/v1-5-6-release-notes-draft.md`; the 1.5.5 notes carry "Added by the
   re-pointed tag" and "Known issues".
7. **WRITE-SPINE-1 step 4** after the v2 label: retire the ZS-9 refusal and R-011's cast arm
   with dated rows.

**Side lanes (Sonnet or Muse, beside the Opus lane):**
- FAIR-POOL-HANG-1 step 0 (`fair-pool-hang-under-load-1-card-2026-10-22.md`): name the blocked
  native frame of a stuck small-fair-pool worker.
- ICE-HADOOP-HINT-WINDOW-1 (card 2026-10-22; owner: a product-fix unit, seam ledger C-029).
- ZONE-HORIZON-INSTANT-1 (card 2026-10-22, from seam ruling ZS-7).
- VALUES-ALIAS-COLUMNS-1 (card 2026-10-23): RePark should refuse
  `MERGE … USING (VALUES …) AS s(cols)` at parse with Spark's `[COLUMN_ALIASES_NOT_ALLOWED]`
  text; today it fails at resolution. Refusal text only.
- NTZ-CAST-OFFSET-TEXT-UPDATE-1 (card 2026-10-23, seam fold 4).
- **Uncarded seam neighbour** (Muse round 4, out of scope): a plain `UPDATE` setting a
  `TIMESTAMP_NTZ` field from `add_months(...)` stores UTC midnight on main and head
  (`1769904000000000` in New York) where Spark stores session midnight (`1769922000000000`);
  pre-existing, identical on both builds. Card it before anything else touches that door.
- Owner items: the fork lock bump (ctutils 0.4.5, RUSTSEC-2026-0381/0382/0386);
  FORK-NS-UNIT-FAIL-CLOSED-1 at the next repin; re-evaluate the two-lane rule and the Muse
  verifier rule by 2026-11-22.

## 5. Open questions for the owner (ask in plain text; do not block on them)

- The cross-read hang's native stack and its fix round (section 2).
- The v2-slip-versus-label-on-time choice the pathway assumed as a slip.
- Whether the add_months UTC-midnight neighbour is carded into the spine's step 2 or stands alone.
- The fork lock bump and FORK-NS-UNIT-FAIL-CLOSED-1 timing.
