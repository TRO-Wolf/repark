# map — scripts/coordinator/

## Purpose

This directory preserves tooling from an earlier delivery process. The coordinator
is inactive on this branch. Both entry points stop before launching a unit when
the retired handbook is absent. The reference below describes the earlier tooling.
For active work see [STATUS.md](../../STATUS.md).

## Contents

- `env.sh` — the only place paths live. Sourced by the six path scripts (`start`, `drive`, `status`,
  `gate`, `review`, `pr`); the engines read only `COORDINATOR_*` knobs with defaults. `COORDINATOR_ROOT` (campaign
  root, default `/tmp/oc-worker`), `COORDINATOR_LIB` (sibling tooling: `build-slot.sh`,
  `local-gate.sh`, `comment_ban.py`, `drive-merge.sh`; default `$ROOT/_lib`), `COORDINATOR_SCRATCH`
  (where lane clones and worker output live, default `/tmp`), `COORDINATOR_MERGE_QUEUE`,
  `COORDINATOR_GH_OWNER`. Today the
  sibling tooling in `$LIB` (`r7-launch.sh`, `r9-lane.sh`, `local-gate.sh`, `drive-merge.sh`) still
  writes under `/tmp` and `/tmp/oc-worker` regardless of these variables, so a non-default root or
  scratch only moves the coordinator's own files and is not a supported way to run; the variables
  exist for the day that tooling takes the same names.
- `start.sh` and `drive.sh` — the former service launcher and driver. Both
  require the handbook and exit with status 1 without it.
- `status.sh <run-dir> <unit> [full|quiet]` — the world as the lane sees it: active worker units,
  the newest round per worker family (exit, hand-back present), the clone's head and dirtiness, the
  local-gate result, the PR states (cached five minutes), the merge-queue tail, and the count of
  claims lines addressed to it. `quiet` omits the time, the clone line and the merge-queue tail so
  the driver can fingerprint it; when the PR cache refreshes and `gh` fails, the previous line for
  that PR is kept rather than replaced, so a `gh` outage does not wake the driver.
- The digest (`status.sh … full`, first block, `## since your last tick`) — measured on 2026-09-22
  over 294 ticks: the median tick spent 9 turns and $0.45, its first 4–6 turns re-discovering the
  world by hand, and every later turn re-reading that. The driver now computes the delta in bash so
  the model reads about 1.5 KB and acts. It is relative to the marker `$RUN/.digest-<unit>`, one line
  `lines=<claims lines> main=<sha> t=<epoch>` whose mtime is `t`. The driver takes `t` and the
  claims line count just before it compiles the prompt, and writes the marker after the tick ends.
  Anything that lands while the model is acting is therefore shown again next tick, never lost; the
  worst case is a line the lane already saw. The block holds: main's short sha from
  `gh api …/commits/main` (cached five minutes in `.maincache-<unit>`) and whether it moved against
  the marker; per lane, every worker round whose `exit` is newer than the marker (`ended:` with
  exit, hand-back `yes|no|text`, the hand-back's status and commit count, or the `meter.txt` /
  `runs.tsv` line when there is no hand-back), active units started after `t` (`started:`), and
  `<lane>-*.done` files newer than the marker; one `pr` line per PR with CI folded into
  `green|red:<names>|pending:<k>`, the head's short sha and `behind_main` from `mergeStateStatus`;
  every claims line after the marker's count that names the unit or is a ruling (with no marker,
  or a claims file that shrank, the last 15 such lines); the claims total; free disk and memory.
  `ended:` names a round `<family>-<lane>`, not the systemd unit, because the unit's
  `HHMMSS` suffix is the launch time, which can differ from the round stamp. The PR lines come
  from the same single `gh pr view` per PR as the older block, cached in `.prcache-<unit>.d`
  beside it. `quiet` shows none of the digest's times or counts; it adds only the lane's done-file
  names and the `pr` lines, so the fingerprint moves on a push, a CI change or a new done-file.
  Every external call degrades to `(gh failed)` or an absent line rather than aborting.
- `verdict.sh <lane>` — the critic-verdict reader. The longest 10 % of ticks (28+ turns, 28 % of
  the cost) were critic verdicts and hand-backs judged by reading raw files. It picks the newest
  round, by stamp, across `$ROOT/codex-worker/xr-<lane>/` and `$SCRATCH/grok-worker/xr-<lane>/`, and
  prints `VERDICT PASS|NEEDS_REMEDIATION|VOID|RUNNING|NONE`, the engine, round and head the
  critic states, `tools= turns= cost= valid=`, and one `finding <id>:` line per question (the
  first 160 chars). Codex: the verdict word is the first word of `handback.json`'s summary, and
  turns and tools come from the `runs.tsv` row for the lane and stamp (columns 7 and 8).
  Grok: the first word of `out.json`'s `structuredOutput.summary`. Tools are the sum of
  `modelUsage.*.modelCalls`, because the CLI's JSON carries no tool-call count. Cost comes from
  `total_cost_usd`. A round is `VOID` when tools < 3, when the summary does not start with a
  verdict word, or when the hand-back is missing, and the reason is printed. A round with no
  `exit` file is `RUNNING`. Exit codes: 0 PASS, 1 NEEDS_REMEDIATION, 2 VOID, 3 RUNNING or NONE.
  The head is the first sha after the word "head" in the summary, else its first 40-hex sha.
- `engine-<name>.sh <workdir> <prompt-file> <out-dir>` — one bounded model call, writing the raw
  output plus `meter.txt`: `grok` and `glm` write turns/steps and `cost_usd` (0 when the CLI
  omits it); `muse` writes tool count and terminal state and `sol` token counts — neither reports
  a cost, so their lanes show no dollar figure, which means unknown, not free. `grok` (grok-4.7, effort `COORDINATOR_EFFORT` default xhigh), `grok47` (alias),
  `muse` (muse-spark-1.3-contributor, max), `glm` (opencode on zai/glm-5.3), `glmflash` (alias on
  glm-5.3-flash), `sol` (codex on gpt-5.6-sol, high). Model, effort, turn cap and tick timeout come
  from `COORDINATOR_MODEL`, `COORDINATOR_EFFORT`, `COORDINATOR_TURNS`, `COORDINATOR_TICK_TIMEOUT`
  (`COORDINATOR_VARIANT` for `glm`). Files: `engine-grok.sh`, `engine-grok47.sh`, `engine-muse.sh`,
  `engine-glm.sh`, `engine-glmflash.sh`, `engine-sol.sh`. The Claude engine is not in the repo.
- `gate.sh <lane> <crates…> <pytest paths…>` — queues the local gate under `build-slot.sh` and
  returns at once; the result lands in `$ROOT/<lane>-localgate.done`.
- `review.sh <lane> <brief>` — clones the lane's clone to `rv-<lane>`, points origin at GitHub with
  pushes disabled, fetches main, and launches the Grok critic (`COORDINATOR_CRITIC`, default the
  grok-worker skill) read-only on it. The verdict is the first word of the hand-back summary.
- `pr.sh <lane> "<title>" <body-file> [draft]` — refuses a dirty tree, a clone without the pre-push
  hook, a foreign commit identity, a banned trailer, a comment-gate failure or banned PR-body text;
  then pushes with an explicit lease and opens or updates the PR. The banned-trailer patterns are
  spelled with bracket classes so the tree never carries the literals the pre-push hook forbids.
- `claude_usage.py` — token accounting over transcript JSONL: per-file turns and token sums
  plus a total row, table or `--json`, with a `--since` stamp filter. `idle_turns` counts
  assistant turns with no state change and no decision: every tool call names Read, Grep,
  Glob, ToolSearch, ListAgents, ReadNotifications or Monitor, or is a Bash call whose
  command starts with `cat `, `tail `, `head `, `ls `, `grep `, `wc `,
  `systemctl --user list-units`, `git log` or `git status`, and the text is under 200
  characters; `idle_pct` is `idle_turns / turns`.
- `tests/` — the coordinator's own pytest dir (see `tests/map.md`); home of the
  `test_claude_usage.py` fixture test.

## Known weak spots (open, from run 27)

A running `drive.sh` keeps the code it started with, so a patch reaches only lanes started after it
(A17); the claims file is a plain text file any writer can clobber (A16 — a locked append helper is
owed); a provider outage counts as failed ticks and can spend the restart budget; a critic PASS must
not outlive the diff it judged (B12 — `review.sh --reuse <hash>` is owed).
