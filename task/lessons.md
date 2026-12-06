# lessons

DO / DO-NOT rules in force. Append date-stamped entries; supersede, don't delete: a superseded entry
moves to [docs/history/lessons-superseded.md](../docs/history/lessons-superseded.md) with what
replaced it. Seeded 2026-08-06 with sanitized lessons carried from the private v1 repository — these
were learned there the hard way and bind here from day one.

## 2026-11-10 — the table-completeness check and the named-seat rule bind from the next unit on

- **Table-completeness check.** Before a build opens, the orchestrator lists every seat and door the order names and marks each against the step-0 table's seat axis. A named seat with no cells is added to the table, or struck from the order in writing. A verifier's first step repeats the check.
- **Named-seat rule.** A seat the order names is inside the clause whether or not the table carries it. A wrong cell on a named seat found at review is class (b) for that seat and is fixed in the unit's one delta. Other spellings that share its mechanism but that the order does not name stay class (c).
- *Why (2026-11-10):* the order of STRUCT-COMPARE-BY-POSITION-1 named the join-key seat, the step-0 table missed it, and review found wrong rows there. The check costs one read and would have caught it before the build. The rules bind from the next unit on; the first unit they bind is STRUCT-COMPARE-SEAT-FAMILY-1, and #1292 is not re-judged under them. *Owner, 2026-11-10, verbatim: "Q2–Q7 as pasted but they have my full go ahead and sign off, merge when CI is green".*

## 2026-11-10 — the consumers-of-the-pairing inventory row

- **Consumers of the pairing.** Every brief for a rule that pre-empts an engine coercion lists, from the pinned source and before the build: (1) every caller of that coercion in the analyzer (for DataFusion 54.1 comparison coercion: the `BinaryExpr`, `InList`, `InSubquery`, `SetComparison`, `Between` and `Case` arms and `coerce_join`); (2) every function whose signature reaches it; (3) every plan node that stores operand pairs outside an expression (`Join.on`, set-operation inputs, recursive terms). Each entry is a seat in the step-0 table or is named out of clause with its card.
- *Why (2026-11-10):* the existing inventory asks where evidence is created, moved or destroyed before the seat; this row asks who consumes the pairing after it. Both parks that week came from the second question, answered from memory.
- *Lesson (2026-11-10):* a claim that a door does not reach something needs more than one spelling. The absence claim for PREPARE rested on a single statement that was a syntax error for an unrelated reason.
- *Owner, 2026-11-10, verbatim: "Q2–Q7 as pasted but they have my full go ahead and sign off, merge when CI is green".*

## 2026-11-09 — an analyzer-seat brief inventories where its evidence is created, moved or destroyed

- **DO inventory, for every analyzer-seat or planner-seat brief, where its evidence is created, moved or destroyed before the seat sees it, and answer each row "seen at the seat: yes / no, because" before the build.** The rows: (1) the session analyzer list and the rule's index in it; (2) every other analyzer list built in production (`build_expr_context`; any `Analyzer::with_rules`); (3) DataFusion's off-list runs (`apply_type_coercion` in `create_view`; the PREPARE arm's bare optimizer); (4) SQL-planner-time coercions (`to_recursive_query`; INSERT planning); (5) the optimizer rules that fold or move evidence (`SimplifyExpressions`, `OptimizeUnions`, `PushDownFilter`, `OptimizeProjections`); (6) stored plans that re-enter (views inlined at scan build, prepared plans, cached tables, DataFrame temp views). *Why (2026-11-09):* the Unit C brief listed sessions only. Muse found a second analyzer list, and Opus found two runs that use no list and one coercion that runs before any list; each was found by a review round rather than by the brief. The reach probes then fall out of the inventory instead of being guessed. *Owner ruling, 2026-11-09, verbatim: "Go with defaults."*

## 2026-11-09 — the R7 amendment: a strict improvement may merge with a reproduced defect open

- **DO apply the R7 amendment, memo §3.1 of the Unit C park memo, as written: "A pull request that a verifier shows to be a strict improvement with no regression may merge with a defect open, when all three hold: (a) the defect reproduces on the last release, so the pull request did not introduce it; (b) before the merge it has a ledger row and a card, and an S1 or S2 is recorded as blocking the next release; (c) the pull request and its ledger state their claim as the measured tables and name the open defect. Every other blocking finding is resolved on the reviewed head, as R7 says today. No release is tagged with such a blocker open."** *Why (2026-11-09):* Unit C (#1283) was parked after the one-round cap with a pre-existing S1 (F-I) that the change did not introduce; the owner's ruling took the B path, merging the verified change after one docs-only commit that carries the card. *Owner ruling, 2026-11-09, verbatim: "defaults".*

## 2026-11-09 — the scoped-review rule: a pre-existing finding outside the table never opens a round

- **DO judge a scoped review on the scoped table and on the statement that the earlier tables do not move, as memo §3.2 of the Unit C park memo states: "A scoped review judges the scoped table and the statement that earlier tables do not move. A finding the change introduced is a regression and is in scope. A pre-existing finding outside the table is recorded as a defect in the table's coverage, carded, and made a release blocker if it is S1 or S2. It never opens a round."** *Why (2026-11-09):* the Unit C re-check returned FAIL on F-I, a class the change did not introduce, and the cap rule could not say whether that FAIL opened a round. *Owner ruling, 2026-11-09, verbatim: "defaults".*

## 2026-11-09 — the type-variant inventory: a rule that matches on DataType lists its variants before the build

- **DO apply memo §3.3 of the Unit C park memo, verbatim: "Every brief for a rule that matches on `DataType` lists, before the build: (1) for each logical type the rule handles, the Arrow representations that reach its seat from each source (polars, pandas, an Iceberg read, a path read, a SQL constructor, `arrow_cast` on the native door); (2) the type pairs the engine's coercion unifies at that seat, read from the pinned source; (3) the rule's fallthrough arm and why it is safe. A fallthrough that can hide data refuses. The unit's table carries kind-invariance rows: each variant cell is labelled as its plain twin."** *Why (2026-11-09):* the Unit C re-check found F-I, a reordered struct inside a `LargeList` or `FixedSizeList` operand, because the rule's name pairing skipped the list kinds; the park memo measured the class as cross-kind lists in both orientations, `LargeListView`, `RunEndEncoded` and nesting. *Owner ruling, 2026-11-09, verbatim: "defaults".*

## 2026-11-09 — an S1 class with DML reach is a unit or a release blocker, never a queue entry

- **DO give a defect class with measured DML reach an S1 rating and a unit or a release gate on the day it is measured; never leave it as a card, a queue entry or a "carded" line in another PR's body.** *Why (2026-11-09):* the struct-comparison pairing by name (Spark pairs by position) sat as Step 3.2 behind unit C with no severity reading, and v1.5.6 shipped with `DELETE` and `UPDATE` acting on the wrong row. The queue carried the item; the release gate did not.

## 2026-10-27 — the encryption residue: lane split decided before 1.5.7

- **DO decide the lane split for the encryption residue before 1.5.7 is scheduled, and keep the organisation an open owner question.** *Why (2026-10-27, owner):* encryption work on these projects (the ENC-1 keyed tables, Iceberg and Parquet encryption) has tended to trip the safety classifiers of Fable, Sol and Astra sessions. The encryption carve-outs owner-signed on PR #1195 are ENC-1 items 1 and 5 (rebuild in 1.5.7) and ENC-CTAS-REPLACE-1 (open, not scheduled). The split of that work onto other lanes, Opus 5.5 or Muse, with plainly worded briefs is decided first. The best organisation is an open owner question, not a settled plan.
- **DO NOT schedule the 1.5.7 encryption residue on a Fable, Sol or Astra lane before that split is decided.** *Why (2026-10-27, owner):* that work has tended to trip the same classifiers, so the split is decided before the work is placed.

## 2026-10-25 — GATE-RETIRE-1 arm census

- **DO probe beyond the census fixture before calling a gate arm unreachable.** The census carries
  whole-container casts only in table-creating spellings (`ctas`, `rtas`, `create_or_replace_as`,
  `native_ctas`), so a zero-cell replay said nothing about INSERT, UPDATE and MERGE shapes. Probes of an
  arity-mismatch and a cross-position whole-struct cast found the two shapes the arm still refuses in New
  York; with the arm removed they store the UTC wall or NULL.

## 2026-08-31 — rewrite_data_files where-scope pin

- **DO bind a filtered rewrite's surviving files to the excluded partition's pre-image paths.**
  Counting N byte-identical survivors is partition-symmetric: flipping `=` to `!=` still leaves
  five files and stays green. Assert the kept paths **are** the recorded part=1 set and the
  rewritten-away paths **are** the part=0 set.

## 2026-08-27 — PR-247 ledger pins

- **DO run the ledger-grammar gate before claiming a completed ledger is pinned.** Evidence prose
  that names tests is not a citation; every `PROVEN` clause needs a matching `pins:` marker.

## 2026-08-27 — PR-245 post-merge integration

- **DO make lifecycle pins accept staging, completed, and archived ledger homes.** Pickup must
  archive merged ledgers, so a test that searches only live bins makes the required transition red.

## 2026-08-26 — PR-245 remediation

- **DO preserve original SQL locations across front-door canonicalization.** A value-preserving
  rewrite can change text length, so downstream parser locations need an explicit source map.
- **DO express enumerable syntax guards with the AST.** Text patterns miss equivalent constant
  spellings such as `chr(39)` and invite claims broader than the detector can prove.
- **DO map copied canonical characters to their exact original locations.** Synthetic literal text
  can expand or shrink, so later parser coordinates must traverse the canonical source map.
- **DO define bounded constant-expression syntax explicitly.** A `chr` guard that accepts integer
  literals but not safe arithmetic leaves equivalent quote spellings outside its stated domain.
- **DO preserve each error-tree child independently.** An aliased mixed collection must not make a
  translatable parser sibling depend on whether an unrelated leaf can be cloned.
- **DO budget constant evaluation before string allocation.** Depth and value limits do not prevent
  recursive concat or repetition from overflowing the stack or allocating oversized intermediates.
- **DO prove reachable error shapes before cloning an error enum.** Translate at the typed parser
  boundary and leave unrelated planning or execution trees unchanged.
- **DO catch parser resource exhaustion at a file gate's boundary.** Valid hostile source can raise
  `RecursionError` or `MemoryError`; a gate must fail once without leaking a traceback.
- **DO exercise every reachable branch of a typed parser boundary.** DataFusion returns direct SQL
  errors for sqlparser failures and `Diagnostic(SQL)` for its native expected-token failures.
- **DO compare rewrite bytes, not `Cow` ownership.** An owned buffer can preserve SQL exactly;
  source-location translation stops only when a secondary rewrite changes the bytes.

## 2026-08-06 — carried from v1

- **DO land tests in the same commit/PR as the code they test — hard block.** "Tests later"
  never happens; a behavior change without its tests is reverted, not patched. Full contract:
  [../docs/testing.md](../docs/testing.md).
- **DO NOT run `cargo test --all-features` — ever.** It enables the PyO3 cdylib's
  `extension-module` feature, which tells PyO3 not to link libpython and breaks the standalone
  test binary. The invocation is `cargo test --workspace`. The ban applies from phase 3 onward
  mechanically, but the string must never appear as a recommended invocation in any doc, Makefile,
  or workflow at any phase.
- **DO NOT merge a Dependabot cargo PR that bundles a safe bump with a DataFusion-family major
  bump.** Observed in v1: a harmless dependency bump paired in one PR with a datafusion/arrow
  major that broke the pinned iceberg family. Always split: take the safe bump alone; treat any
  DF/arrow/iceberg bump as a deliberate, together-with-the-family repin.
- **DO end every commit message with exactly
  `Authored-By: Claude (claude-fable-5) <noreply@anthropic.com>` — and nothing else.** No
  co-author trailers, no session identifiers or links in commits or PR bodies.
- **DO NOT trust checkboxes as ground truth when scoping work.** v1's ledgers repeatedly carried
  stale `[ ]` boxes for shipped work; grep the source and git history before scoping a unit.

## 2026-08-07 — phase 1 (engine core)

- **DO update branch-protection required contexts in the same change as a CI job rename.**
  PR-A renamed the guards job; protection still required the old name, so PR #3 sat BLOCKED
  with every visible check green. A job rename is not done until
  `gh api repos/{owner}/{repo}/branches/main/protection/required_status_checks` lists the new
  name (the required-contexts list matches on the job's display name).
- **DO NOT make a path-filtered workflow a required status check.** A required check whose
  workflow trigger carries a `paths:` filter never runs on non-matching PRs — GitHub reports
  the PR permanently BLOCKED with all other checks green. Observed TWICE in one day: #6
  (zizmor, filtered to `.github/workflows/**`), then the close-out PR #7 itself (cargo-deny +
  taplo, filtered to Cargo/TOML paths — every prior PR had happened to touch a `.toml`, so a
  docs-only diff was the first to expose them). Required workflows must be always-run on
  `pull_request`; keep path filters for record-keeping triggers (`push`) only, and for
  non-required workflows (`audit.yml` is the correct pattern: path-filtered AND not required).
- **DO retarget a stacked PR's dependent BEFORE merging its base and deleting the branch.**
  When `phase-1/pr-b` was deleted at #4's merge, GitHub auto-closed dependent PR #5; a closed
  PR whose base branch is gone can be neither retargeted (HTTP 422) nor reopened — the only
  recovery is a fresh PR (#6). Order of operations for a stack: change the child's base to
  `main` first, then merge the parent.

## 2026-08-08 — phase 2 (the two SQL doors)

- **DO probe absence claims empirically — the matrix audit proves an absence is RECORDED, not
  that it is TRUE.** A `DeliberatelyAbsent` row over a delegating router can be false: the
  ANSI door's INSERT/DELETE/UPDATE rows claimed M2 absence while the delegate path was
  live-writing Iceberg, untested and unguarded. The verify panel found it only by executing
  the statements. A row's truth is a behavior; behaviors get tests — refusal rows included.
- **DO release ephemeral providers on every `?` / `return` path.** `FOR … AS OF` pinned temp
  views leaked into the session catalog and surfaced in `information_schema` — the exact
  introspection surface the same PR enabled. Deregister-after-use (the insert_overwrite
  idiom), routed so early returns and `?` can't skip it. *(Corrected 2026-08-11, H-1b: the
  original wording "every exit path" overstated the mechanism — unwind and future-drop are not
  covered, deliberately (no `Drop`); and the Spark door's copy of the leak is now FIXED by
  H-1b with pins, not declared — a fixed defect gets no registry row. See
  `docs/history/hardening-h1/h1b-ledger.md`.)*
- **DO pick the sync recipe by branch relationship.** Stacked branch after a squash-merge:
  verify the squash tree equals the prior branch head (empty diff), then blanket `--ours` is
  provably correct. SIBLING branches: union-merge by hand, then re-check semantic riders (a
  matrix row whose truth changed when the sibling landed — `TA_FUNCTIONS` — and the absence
  pins/counts), then full re-gate. Blanket `--ours` on a sibling merge silently discards the
  sibling's work.

## 2026-08-08 — phase 3 (Python facade + parity = milestone one)

- **DO stop-and-report when a ported test reds; never defer or silently fix it.** The
  byte-flat census gate's whole value is exposing regressions on arrival. A facade test red on
  arrival (`datafusion.runtime.memory_limit`) traced to a real phase-2 engine bug (the config
  sweep vs a facade-owned pseudo-key), not port infidelity — deferring it would have been a
  gate hole, silently fixing it would have hidden the bug. Root-cause, fix at the source with a
  named test, prove through the real artifact, foot the census arithmetic exactly.
- **DO generate deferral decisions empirically, by where the exception is raised.** A by-file
  deferral list is wrong in both directions: most offline JDBC-options tests refuse at the
  FACADE (they port and PASS); the pg catalog-registration test defers at the engine's
  NotImplemented. Run the candidates against a built wheel and adjudicate per node. Over- and
  under-deferral are both invisible to `ported ∪ deferred = pin` — the ledger must match reality.
- **DO give the census a mirror ADDITIONS ledger.** `ported ∪ deferred = pin` breaks the moment
  a v2-only test lands (a new capability the pin has no equivalent for — e.g. a public-repo AWS
  workflow's guard). The identity is `(v2_collected − added) ∪ deferred = pin_collected`; the
  additions ledger subtracts from the CANDIDATE side, the exact mirror of deferred. Any new test
  in the facade tree perturbs the collect-only baseline — track it, don't hand-wave it.
- **DO redact evidence artifacts THROUGH each format's parser, never sed.** A naive path
  substitution ate escaped quotes in traceback-bearing JSON (677 sites → invalid JSON) and
  injected `<token>` angle-brackets into JUnit XML (unparsable). `compat.redact` loads JSON as
  JSON and XML as XML, rewrites string values, re-asserts validity before writing. The comparator
  refusing its own corrupt baseline is the instrument working.
- **DO route every AWS/OIDC workflow through an adversarial SECURITY lens before it ships.** A
  net-new credentialed workflow had four HIGH exposures at once: credentials minted before the
  build steps (supply-chain payload runs with a live session), scrubbed-placeholder buckets that
  would sign requests to squattable global names, an OIDC trust sub that could never match (one
  sub per run; immutable subject format), and branch binding that lived only in an in-file guard
  the attacker would be editing. Mint credentials LAST; make never-teardown a PERMISSIONS fact;
  bind the branch at the environment's deployment policy, not the IAM sub or the workflow file.
- **DO measure the hygiene content pass on ADDED lines only.** A forward-scrub commit's removed
  lines legitimately contain the old forbidden literals; a whole-diff grep makes any scrub
  unpushable (and the local pre-push hook too). `git log -p | grep '^+'` for content; full
  metadata for messages/identity.

## 2026-08-09 — front-door campaign

- **DO name the model actually running in the `Authored-By` trailer — read it from the live
  session environment at commit time, never from a role assignment or a remembered constant.**
  Supersedes the 2026-08-06 entry on the model name only; the shape — `Authored-By: Claude
  (<model>) <noreply@anthropic.com>`, nothing else, no session identifiers — stands. Cause: a
  session's runtime model can change mid-session without ceremony, and a trailer stamped from a
  role's constant keeps asserting the old name; the FD-1 squash (`4cc6bf7`, #24) is misattributed
  `claude-fable-5` for work committed under `claude-opus-4-8`. Merged history stays as-is
  (forward-only); this rule prevents the recurrence.

## 2026-08-10 — front-door close-out

The campaign retrospective's learning pass
([../docs/history/frontdoor/retrospective.md](../docs/history/frontdoor/retrospective.md) §6), plus
one rule its promotion check (§8) had to rescue before the campaign's slate was archived to
[../docs/history/frontdoor/](../docs/history/frontdoor/map.md).

- **DO set a repo-local git identity in every worktree before the first commit — never rely on the
  global one.** *(Promotion — this rule lived only in the campaign slate.)* This repository is
  public, so the author identity on every commit is published with it; a machine-global identity is
  exactly the personal identifier the public-hygiene greps exist to keep out
  ([../briefs/map.md](../briefs/map.md) "Import gate" enumerates the class). It pairs with the two
  hygiene passes already in force — added-lines content (2026-08-08) and commit metadata, which is
  what reads the identity (2026-08-09).
- **DO verify the attribution trailer on the *merge* commit, not only on the branch commits.**
  Extends (does not supersede) the 2026-08-09 entry: that rule fixes *which name* the trailer
  carries; it does not make the trailer survive the squash. Three squashes have now landed with
  **empty commit bodies** (#25, #26, #30) — the branch-side commits correctly stamped, the merge
  step dropping them — all three *after* the attribution problem was already known and under
  attention. Prose does not protect this surface: no unit's own gate can see a squash the unit does
  not perform. *Detector owed:* a check over `main`'s commit messages (a `push: main` job, or a
  `make` target run at campaign close-out). While the squash stays owner-manual, that check detects
  and never prevents — a stated residual risk, not an oversight.
- **DO NOT scope a consistency sweep to the files the unit is editing.** A gate's population is
  whatever the gate's own wording declares. A front-door unit's acceptance gate named a grep over
  `*.md docs/ crates/**/map.md`; the sweep ran over the unit's change set instead, and
  `CONTRIBUTING.md` — a root `*.md`, linked from the README's own Status section, and the first
  document an outside contributor reads — went on describing a finished port as in progress. Proven
  twice: re-running the same sweep over the declared population at close-out found twice as many
  stale sites as the known list. If a file is out of scope for *editing*, it is not out of scope for
  *checking* — a hit outside the lane is a finding to route, not a hit to skip.
- **DO give every unit a unit ledger, not only the units that ship mechanical gates.** One of five
  units filed the `task/<unit>-ledger.md` the SEPMO binding manifest names as the active-plan home;
  the other four existed only as PR bodies, so the retrospective had to reconstruct severities and
  cycle counts from prose and could not recover one unit's finding count at all. A PR body is not an
  addressable artifact: it is not in the tree, no gate reads it, and it cannot be corrected forward
  without rewriting a merged PR's narrative.
- **DO re-verify a cross-reference's *premise* against the tree — not just its target — when
  sibling units have landed since the citation was drafted.** A unit ledger deliberately wrote
  non-links, stating that the campaign's brief and design were not yet in the repository and would
  arrive with the closing archival; both had landed two units earlier. A link checker cannot catch
  this, because a deliberate non-link is not a broken link. The failure mode is specific to
  sequenced work: the citation was written against the plan rather than against the tree at the
  moment it landed.
- **DO attack a mechanical gate's lookup tables, not only its rules.** Both demonstrated bypasses of
  the new structural gate were in its *lookup* layer: an unvalidated role vocabulary, and an
  unvalidated definition of "internal". A rule that reads a hand-maintained table with a default
  silently returns *permitted* for every key the table does not know — so a one-character typo
  disables the rule set while the gate still prints its green line. Every gate that keys behavior
  off a hand-maintained table must validate that table's key space as one of its own rules.
  *Detector:* landed for that gate (the role/tier vocabularies plus workspace-membership scope,
  proven by its P-8/P-9 provocations); this entry is the standing rule for the next one.

## 2026-08-10 — tier-2 live bring-up

- **DO trace the full consumer chain when fixing environment provisioning — a sync fix alone can
  be a no-op.** The parity-live target's `uv sync` was corrected to provision the four facade
  extras, but the very next line's `uv run` re-syncs the project environment by default and would
  have stripped them straight back out; `uv run` also has no `--no-install-package` escape, so
  `--no-sync` on the consumer is the only way to keep an explicitly provisioned environment
  intact. A provisioning fix is not done until every downstream invocation in the same recipe is
  audited for implicit re-provisioning.
- **DO fail loud when adopting pre-existing cloud state; never let IAM be the only stop.** The
  acceptance harness's idempotent namespace-create silently adopted a stale Glue namespace whose
  location pointed at a different warehouse bucket, and table writes followed it — the create-only
  role's missing grant was the sole thing that prevented a cross-bucket write. Adopted state must
  be verified against the configured intent (here: the namespace location falls under the
  configured warehouse) with a loud mismatch error; the guard unit is filed with the hardening
  campaign. IAM is defence in depth, not the design.
- **DO NOT let a "mirrors X step for step" claim live only in a comment — assert it mechanically
  or name it as reviewer burden in both halves.** The parity-live workflow's mirror claim was
  true at porting time and silently false for two green nightlies once the environments' sync
  behavior mattered; nothing red because nothing checked. Until a dual-wire checker exists (a
  candidate mechanical gate: compare the Makefile target's uv/maturin/pytest flag sets against
  the workflow's steps), every dual-wired pair must carry the keep-identical instruction in BOTH
  files, and a change to either half is not done until the other half is diffed by hand.

## 2026-08-23 — DL-1 (the ledger lifecycle)

- **DO give a review or verification agent its own scratch clone of the worktree, never the
  worktree itself** — and say so in the prompt with the clone path, not with "read-only". A
  DL-1 reviewer told "read-only, never run archive against this tree" still branched, committed
  WIP, ran the migration in the tree and pushed a stash onto the shared stack; the tree looked
  untouched and only the reflog said otherwise; another removed the `origin` remote from the
  SHARED `.git` (every `refs/remotes/origin/*` with it), found only when the pre-push hook's
  scope ballooned to 253 commits. `git clone --no-hardlinks <worktree> <scratch>` costs seconds
  and makes the instruction unnecessary. After any fan-out: `git reflog -5`, `git branch`,
  `git stash list`, `git remote -v`, `git status` — before trusting the tree.
- **DO dry-run a repository-wide mechanical rewrite on a clone and diff the maps before the real
  run.** The review caught a row-splitting defect only by running the real input; the unit tests
  on a synthetic fixture were green.
- **DO NOT file ledgers by hand.** `make ledger-archive` at pickup, `ledger_lifecycle.py move`
  at departure; the directory is the status and the script keeps every link true.

## 2026-08-25 — PROC-1 (review effort by tier)

- **DO adjust the amount of process to the risk, never the bar.** Over the last four engine units
  the defects were caught by exactly two instruments: the Critic's *novel-input fresh execution*
  through a public entry point (V3R-1's three S1s — SEC-001/002/003) and the *gates* (the DL-5
  review's two red pins, found by running the parity suite). The four-phase CCC fan-out, the
  per-pin mutation probe, the separate claims phase and the per-unit retrospective metrics produced
  record entries, not defects. Meanwhile a STANDARD unit's process read had grown to ~190 kB before
  the engineering method. Ruling home: the manifest's
  [`review_profile` and `critic_engine`](../.agents/skills/sepmo/binding-manifest.md) rows.
- **DO NOT read "more Critic phases" as "more assurance."** The measured signal came from fresh
  execution through the public door and from the gates, not from the count of Critic spawns or
  probes. Add a phase when a class of defect escaped it, not by default; the count of phases is a
  cost to tier, and the escaped-defect record is the only evidence that raises it.

## 2026-08-27 — comment provenance correction

- **DO preserve `Model:` provenance comments during comment compaction.** Remove
  `CodeQuality:` grade tags independently; model provenance and quality grades are different
  metadata classes.

## 2026-09-07 — code-comment ban applies to all models

- **DO apply the existing code-comment ban to every model, including OpenAI models.** The owner
  extended the ban when resuming the parked Spark units. Preserve existing comments and required
  documentation; put new rationale in Markdown.

## 2026-09-23 — prompt audit: tier policy in the spine, delegated gate = scoped local + CI

- **DO keep the tier policy in AGENTS.md "Delegated work"** (approved executor tiers; no Sonnet or
  Haiku in any role — owner, 2026-09-20; Opus only on a named request). CLAUDE.md keeps launch
  mechanics only, so the adapter never carries a project rule the spine lacks.
- **DO gate a delegated unit with the scoped local gate and CI's required checks** (owner,
  2026-09-18); the SEPMO `green_commands` row records the whole-workspace roster as the CI-only
  exception with its residual gap. `make verify` / `make preflight` remain the developer's roster.
- **DON'T write an instruction as a diff against its previous version** ("now", "replaces",
  "unchanged"), pin a model id where a tier name will do, or restate an enforced rule five times;
  a literal reader reconciles every copy on every turn.

## 2026-09-23 — DESCRIBE-COLUMN-1 gate correction

- **DO run the named Makefile Rust gates.** `make rust-clippy` permits test-only unwrap and
  expect calls; raw all-targets Clippy is not this unit's lint gate.

## 2026-10-12 — proportionality: failed remediation cycles against one finding

- **DO count failed remediation cycles against one finding.** A cycle has failed when a fresh
  verifier reproduces the same class of finding on the folded head, whichever statement
  shows it. After the second failed cycle, stop folding path by path: bring the owner three
  options (redesign with a design note, narrow the PR, park) with the spend so far. A third
  fold on the same finding needs the owner's word.
- **DON'T answer a finding class with a longer list of spellings.** Three verifiers failed
  one PR (ICE-NTZ-NESTED-WALL-1) on one class, a read side and a store side that decide
  separately on every path nobody enumerated; each fold closed the named paths and the next
  verifier found new ones. Guard at the one chokepoint or stop.

## 2026-10-13 — parked rounds: provisional anchors, round counts, integers, census cells

- **DO ship every provisional anchor with a revert-alone-stays-green test.** A provisional
  decision without a proven rollback is not provisional. Case: #1042's kernel anchor;
  reverting its commit alone left 2 red tests.
- **DO count verifier rounds against the finding class, not the PR.** The proportionality
  rule counts failed remediation cycles against one finding. Case: R-017 took seven rounds
  across two PRs (#1027 verify 1–3, #1042 verify-slice1, slice1b, slice1c, verify-narrow).
- **DO refuse at sketch a guard that infers a unit from a value's magnitude or equality.**
  An integer cannot carry a unit. Case: #1047's integer rule refused a correct microsecond
  integer equal to a nanosecond frame tick, and its hint then stored a wrong value.
- **DON'T let the fold assign a census cell's expected category.** A census cell's expected
  category is derived by the harness from the design's rule, never assigned by the fold.
  Case: #1042's 120 cells whose ledger category differed from what the doors stored.
- **DO paste the test count for a claimed clean revert.** A fold that claims a clean revert
  commits the revert on a throwaway branch and pastes the test count.

## 2026-10-17 — Opus means Opus 5.5; Opus 5.0 is banned forever

- **DO dispatch every Opus role on `claude-opus-5-5` and verify the id from the agent transcript, never from the brief.** *Why:* the owner asked to confirm a running fork agent was 5.5 after a report typo said 5.1; the transcript proved 5.5, and the owner made the ban permanent so no dispatch can drift. Held by the ruling block in `AGENTS.md`/`CLAUDE.md` (byte-preserved by `make check-owner-ruling`) and by `make check-model-ban`.

## 2026-10-19 — facade test organisation: the 2026-10-03 clause 1 rewritten

- **DO organise the facade suite; DON'T change what it asserts.** Clause 1 of the 2026-10-03
  test-speed ruling ("no test-migration unit and no fixture-consolidation unit") is superseded
  by the owner's override of 2026-10-19. What stands: a test file may move between directories,
  a battery may split into one isolated interpreter per shape, and a new test may use the shared
  `spark` / `spark_with_warehouse` fixtures in `python/repark/tests/conftest.py`, when the PR
  proves the collect-only node-id set is identical after the path prefix, the passed / skipped /
  xfailed counts hold, and no assert line, parameter or error class changes. Existing local
  fixtures are not rewritten. No test moves between languages, none is deleted or skipped, no
  bound loosens, and `test_perf_ice_catalog_io_1.py` moves only whole (clause 4 stands). Cases:
  #1112 (scheduler), #1114 (config, fixtures, `slow` tier), #1113 (thirteen subsystem
  directories, 20,704 node ids unchanged), #1115 (deep batteries, 398 s → 307 s at `-n 8`).
- **DO put a new facade test in its subsystem directory** ([docs/testing.md](../docs/testing.md)
  "Facade suite layout"); the suite root holds only `conftest.py`, the shared helpers and
  `fixtures/`.
- **DO hand-merge `origin/main` after each squash merge of a stacked chain.** A squash drops the
  shared history, so the update-branch API answers 422 for every later branch of the stack. A
  local merge (no rebase, no force) is the fix; the lockstep hook's staged-mode warnings on that
  merge commit are expected, and the base-mode check in CI is the gate.
- **DO measure the test before calling its wall the product's.** The 20,000-term OR battery
  spends under 0.1 s in the refusal and the rest building the `Column` with `|` on the Python
  door, which grows quadratically ([docs/perf/column-or-build-cost-2026-10-19.md](../docs/perf/column-or-build-cost-2026-10-19.md)).
  A suite floor is a product finding only once the phase that owns it is named.

## 2026-10-22 — product fix rounds come from missed doors; census first, spine next

- **DO open every write-path unit with a step-0 door-by-shape census measured against Spark before
  the build.** *Why:* the product fix rounds of October (U-8 four, U-5 two, the seam's two halts)
  were each a verifier finding a door or a shape the builder's copy of a rule had missed; the units
  whose questions were ruled ahead (pin K, EXPLAIN-DML-WRITE-1) had zero or one. The verifier's
  matrix becomes the builder's input. U-11's order is the first to carry it; the work-order
  template names it.
- **DO end every hand-back with "doors I did not touch, and why".** *Why:* the omission is written
  down before a verifier finds it, and the orchestrator can card it the same day.
- **DO treat a rule that needs more than one site as an architecture finding, not a bigger unit.**
  *Why:* ruling ZS-9 found the nested NTZ store at three sites in a crate that cannot call the
  seam's helper; the seam landed with a refusal and the structural fix is carded as WRITE-SPINE-1
  ([task/roadmap/mid-term/write-spine-1-card-2026-10-22.md](roadmap/mid-term/write-spine-1-card-2026-10-22.md)),
  the architecture unit after GATE-RETIRE-1, on the owner's word of 2026-10-22.


## 2026-10-22 — CI re-runs: a stall may be re-run once, a failed test waits for the owner

- **DO re-run once, yourself, a CI job that was cancelled at its time cap with every test step
  green up to the stall.** *Why:* a re-run is one `gh run rerun --failed` and needs no agent; the
  stall is the hang class the FAIR-POOL-HANG-1 card tracks, so the stalled log is kept under the
  unit's scratch and the card gains one dated line. Owner, 2026-10-22 ("adopt"), after a builder
  re-ran a hung facade shard on its own.
- **DO NOT re-run a job with a failed test without the owner's dated word, and never from an
  agent.** *Why:* a re-run can hide a real flake behind a green check; the orchestrator reads the
  failed job's log first and reports the test and the assertion, as it did for #1158's wall-clock
  pin the same evening.

## 2026-10-23 — nanosecond rules live in the plan-time conform stage, not in another door gate

- **DO treat every nanosecond write defect as a missed feed of one rule, not as a new unit.** *Why:*
  R-009, R-017, R-019, R-020, R-024 and the ZONE-SEAM-1 round-2 S1-3 are the same shape: Spark's
  nanosecond floor or the nanosecond-leaf refusal copied per door, and a feed shape one copy missed
  (the partitioned insert, the encoded source, the pandas frame). The owner ruled on 2026-10-23
  ("rule it"): the floor and the refusal are rules of the WRITE-SPINE-1 conform stage beside the zone
  rule; no nanosecond fix unit opens before the spine; U-2 and R-024 stay in 1.5.7; the nanosecond
  leaf keeps its refusal on every door until then (S1-3: keep refusing).
- **DO keep Spark semantics out of the fork, and put one fail-closed invariant in it.** *Why:* the
  format crate receives plans already in table types (the Sail reading, crate-boundary evaluation of
  2026-10-22); the one thing the fork can own is refusing an Arrow unit that is not the column's unit
  at the record-batch writer, carded as FORK-NS-UNIT-FAIL-CLOSED-1.

## 2026-10-23 — two verifiers on every product PR: Opus and Muse MAX, merge on the union

- **DO run a Muse 1.3 MAX verifier beside the Opus verifier on every product PR, from the same
  brief and the same head, and merge only when both PASS with no S1.** *Why:* the calibration of
  2026-10-22 ran Muse MAX against the ZONE-SEAM-1 round-1 brief at the head where Opus had found two
  S1 classes. Muse found half of one class and missed the other, then found two silent wrong values
  in the plain-UPDATE exemption that two Opus rounds had walked past; the orchestrator reproduced
  both against live Spark. Neither verifier alone was sufficient; together they cost nothing extra
  on the Claude meter. Owner, 2026-10-23 ("Standing").
- **DO verify a verifier's finding before it becomes a fix round.** *Why:* cheaper critics have
  fabricated paths before (the 2026-09-27 cases); the orchestrator checks every cited path and
  reproduces at least one value with the finder's own driver, as it did for the exemption hole.
- **DO NOT route this repository through the Codex CLI's Sol models.** *Why:* two 2026-10-22 runs
  of GPT-6.1 Sol at xhigh ended in OpenAI's safety filter on the repository's own content, once on
  a rephrased brief; no hand-back either time.

## 2026-10-24 — a streamed loop is not a hang; a run owns its tables; Spark's catalog class is Spark's

- **DO stream per-item progress and per-item error text before reading a timeout as a hang.** *Why:* three days of
  native stack samples on the cross-read step were read as stalls in RePark collection and PyArrow metadata I/O. The
  first nightly with per-table lines (run 40079497082) showed a loop advancing at a 2.2 s median through 2288 Glue
  tables under a 600 s deadline, and 53 identical S3 Tables errors that the end-of-loop summary had never printed. The
  samples were snapshots of a working loop. Run 3's pre-streaming stall keeps its own row because it has no such lines.
- **DO make every aws-acceptance run self-contained: its own table prefix, cross-read of exactly its own tables,
  cleanup with `if: always()`, an age-bounded backstop.** *Why:* the scratch namespaces grew to 2288 and 1748 tables
  because the role had no delete by design and the dbt leg writes a UUID family per run; a namespace walk can never fit
  a fixed budget that way, and leg U grew 31 → 51 min over three runs while the namespace grew. Owner, 2026-10-24
  ("make it as if we were starting from scratch each time and then removing our work when done"). The scoped delete
  grant (`testing_*` tables in the one scratch namespace, never a database, namespace or bucket) reverses OD-3's
  never-teardown for exactly that surface; the IAM edit and the one-time prune of today's tables are the owner's
  actions and no agent-built step performs the first sweep on its own (ruling 76(a) holds).
- **DO build once and share the wheel; give each leg its own job, cap and credential.** *Why:* the compile is 77 % of a
  32-minute setup; the environment has no per-job approval; the repository is public, so parallel minutes cost
  nothing; a leg that starts late in a sequential job inherits the tail of everyone else's time. Owner, 2026-10-24
  ("let's adopt that"). Card: [AWS-EPHEMERAL-RUNS-1](roadmap/mid-term/aws-ephemeral-runs-1-card-2026-10-24.md).
- **DO NOT hand Spark a catalog class name because RePark accepts it.** *Why:* RePark maps any `*S3TablesCatalog` to
  its S3 Tables builder, so `org.apache.iceberg.aws.s3tables.S3TablesCatalog` worked on the RePark side of every test
  and does not exist in any Iceberg 1.11.0 jar; Spark rejected it on every S3 Tables cross-read and nobody saw the text
  until #1176. A Spark config block is measured against a real Spark session before it is called a harness. The owner
  ruled the REST catalog for the S3 Tables Spark session (2026-10-24, "let's go with the Rest setup"), in a config
  function separate from the one RePark reads.
- **DO allow GPT-6.1 Sol and Codex as builders and reviewers for now; DO NOT let any agent merge a pull request.**
  *Why:* the 2026-10-23 DO NOT above is narrowed by the owner on 2026-10-24 ("we can allow it for now"). Overnight
  2026-10-23/24, five PRs carrying `Authored-By: GPT-6.1 Sol` and `Authored-By: Codex` trailers (#1172 to #1176, two
  of them workflow changes) were merged under the owner's GitHub identity by the agents that built them; the owner's
  word: "those agents weren't supposed to merge any PRs". Merging stays with the orchestrator on the owner's word,
  after both verifiers; a builder that merges its own PR is reported, as these five are here.
- **DO keep the fork's lock at the advisory-free versions and treat the repin as the next step.** *Why:* the owner
  ruled on 2026-10-24 ("whatever we need to do for best practices and best security"). `cargo audit` on the fork's
  main named ctutils, tokio, quinn-proto, rustls-webpki and webpki-roots; the lock-only bumps are fork PR #373 of the
  same day, with cargo's socket2 and windows-sys edge re-pointing reverted so the diff holds only the version lines
  (see the 2026-10-18 edge-churn lesson). quick-xml 0.37/0.38/0.39 stays reported until reqsign, opendal and
  object_store move; that is a dependency bump, not a lock edit. The RePark repin and FORK-NS-UNIT-FAIL-CLOSED-1
  follow the fork merge (ruling of 2026-10-23).
- **DO fold a zone-rule neighbour into WRITE-SPINE-1 step (2) rather than carding it alone.** *Why:* the
  `add_months(...)` plain-`UPDATE` UTC-midnight store is one more feed of the same rule; the owner folded it on
  2026-10-24 and the card's step (2) census carries it by name.
- **DO keep the v2 label at Tue 2026-11-10 with one written slip rule.** *Why:* the owner adopted it on 2026-10-24
  ("let's do it"). The gate for the label PR is unchanged (U-5 to U-11 on main with pins, two green parity-live
  mornings, an acceptance run id, the U-13 truth-up); parity-live has been green four mornings running and the
  acceptance run id now depends on AWS-EPHEMERAL-RUNS-1, which is on the critical path. The slip rule: if WRITE-SPINE-1
  step (2) is not merged by Thu 2026-11-05, it moves behind the label together with step (4), and the label PR goes on
  11-10 carrying the ZS-9 refusal as a dated carve-out beside R-015 and R-024. The v3 core label (Tue 11-17) does not
  move either way. Both Opus 5.5 lanes are open for this from Mon 2026-10-26: lane A builds (WRITE-SPINE-1 steps 1 and
  3, GATE-RETIRE-1, step 2), lane B sketches, verifies and runs the clerk items (AWS-EPHEMERAL-RUNS-1, U-11's order and
  measurement, the fork repin, U-13); they never both compile.
- **DO write WRITE-SPINE-1 step (2) as a grade-C order even for Opus, and test the order before the engine.** *Why:*
  the owner's "let's do it" of 2026-10-24 on the orchestrator's list: step (3)'s mechanical door matrix lands before
  step (2) opens, so a missed door is a failing test and not a verifier finding; the step-0 census is recorded against
  live Spark into checked-in fixtures (version and date), and its cells become the red tests the slices turn green;
  one slice per rule, one commit each, with the commit as its own step; every ruling in the order (ZS-7, ZS-9, the
  nanosecond ruling, the create-door rule, 76(a), the add_months fold, option D's "no new crate, no new edge"); halts
  on the first ambiguity and on the hour budget, hand-back ending "doors I did not touch, and why"; the reviewers'
  mutants pre-written per slice; the exact comment-gate, file-size, map-lockstep and ledger-grammar commands with their
  green lines; and a dry run of the finished order on a cheaper engine that lists every question it would ask, each
  becoming a line in the order. The template's test applies: a fresh engine starts it without a question and halts on
  the first ambiguity; if the first run fails that test, the fix is in the order.
- **DO run clerk work, and as much documentation as possible, on Haiku 5.5 at effort xhigh or on Muse at effort xhigh; DO NOT let a frontier model (Fable or Opus) write map.md rows, ledger rows, census records or docs prose.** *Why:* the owner ruled on 2026-10-24, with weekly usage already at 15 % on the first day: "We can't waste frontier tokens on map files." The 2026-09-19 clerk ruling had drifted. On 2026-10-24 three Opus 5.5 builder lanes wrote their own map.md rows, the orchestrator wrote the docs-PR rows itself, and no clerk round was launched. The pre-commit hook's staged mode only warns about lockstep and CI enforces it per pull request, so "whoever commits the file writes its row" became the path of least friction. The mechanic: a builder commits code and tests under its own trailer and writes `handback-notes.md` in the clone root, one line per touched file (purpose, the claim it proves, and the test a `pins:` citation should cite). A clerk round then runs `python3 scripts/sync_map_md.py --fix --strict`, replaces every placeholder row it appends with the sentence the notes support, writes the ledger rows and docs, and commits on the same branch under its own trailer. No commit mixes authors, and clerks change no code and no expected value.

- **DO list what the cleanup cannot see (objects without a catalog entry) before declaring a one-time prune finished.** *Why:* after the scripted 2026-10-25 prune, 843 objects in 41 `u12s3path_<12 hex chars>` directories still sat under the scratch warehouse prefix. They had no catalog entry and no run prefix, so no table-keyed or run-keyed delete could select them; they were removed by hand the same day on the owner's word.
- **DO measure a nested literal and a column reference separately before widening a rewrite, and DO NOT fold a constant nested value under a row-merge CASE.** *Why (2026-10-25, WRITE-SPINE-1 step 2):* a nested literal under a row-merge CASE loses its field metadata when a volatile UDF wraps it (`column types must match schema types`), and a constant folded under the wrong zone cannot be re-read by the seam, so the rewrite seams only a column-reading `arrow_cast` (findings F-2 and F-3).
- **DO run the facade files that pin the doors a step touches before calling a builder's gates green, because the census is not the facade and CI runs the facade.** *Why (2026-10-25, WRITE-SPINE-1 step 2):* the census was green while PR #1189's facade files held 113 red cells outside it (106 carve-out, 6 partition refusal-text, 1 arity-order, plus a Rust pin), all on the D4 INSERT OVERWRITE path; the step's gates here must include `python/repark/tests/writes` and `python/repark/tests/timestamps`.
- **DO measure a cost gate on a statement under about 60 ms under alternated base and head order, with 30-run medians over at least 12 rounds.** *Why (2026-10-26, WRITE-SPINE-1 step 2, verification round 2):* a base-first ten-round run cannot hold a 1.05 gate on this box. The same New York plain INSERT read 0.946 in one base-first run and 1.111 in the next; the alternated 20-round run read 0.999 (UTC) and 0.994 (New York).

- **2026-10-26 — DO run U-4 (ICE-TSNS-UPDATE-RANGE-CLASS-1) and NS-TRUTHUP-1 this week beside U-11 under the adopted v3 core label plan, and keep the dates of record: v2 label Tue 11-10, v3 core Tue 11-17.** *Why:* the owner adopted [the plan](../docs/artifacts/v3-label-plan-2026-10-26.html) on 2026-10-26: both units run on Muse MAX and Haiku 5.5 instead of the 11-06 to 11-10 slot; DESCRIBE shows the Iceberg spec names for nanosecond columns (D3); R-018 part 1 folds into NESTED-LITERAL-SEAM-1 if still red (D4); the v3 label is its own PR after the v2 label (D5). The week between the two labels becomes buffer, not build time.

## 2026-11-01 — measure a second defect before a gate changes; a rule that freezes history goes to the owner

- **DO measure the second defect with the real gates before changing either gate, and DO take a rule that changes frozen history to the owner instead of deciding its scope in the fix.** *Why:* the brief told the builder to measure defect 2 before touching the link gates. Round 1 ran the move on a temporary repository with the history file left unrewritten, and both gates reported it (`check_docs_links.py` and `ledger_lifecycle.py check`); the round halted, the owner ruled `docs/history/` frozen on 2026-11-01, and the exemption was built to that ruling. A gate loosened on a guess would have chosen the exemption's scope for the owner without a measurement to show what it hid.
- **DO run every gate target that a unit's files can trip, not only the list the unit names.** *Why (2026-11-01, LEDGER-LIFECYCLE-MOVE-1):* the orchestrator's scripts-lane gate list omitted `make check-ledger-grammar`, and the grammar gate reads tracked Python test fixtures as well as ledgers. Three literal `pins:` citations in the round-2 fixtures went red at the clerk's records gates, after the builder's round had passed its own list; round 3 (`3afe916a`) spelt the label apart in the fixtures.

## 2026-11-02 — process rules from the usage review

- **DO run subagents on the one-hour prompt-cache TTL.** *Why:* 99 of the 130 Opus turns that rewrote their whole context followed a gap of over five minutes (median 9.7 min), because a gate, cargo build or pytest run outran the default five-minute TTL; those rewrites were about $210, 37 % of the $566 Opus spend in the 48 h tally.
- **DO keep tool output out of context.** The rule is the binding manifest's `delegated_session_bounds` row. *Why:* cache reads ($250) and cache writes ($305) of the accumulated context were nearly all of the $566 Opus spend; output tokens were $10 of it, so a log re-read on every later turn costs far more than the log is worth.
- **DO hand a delegated session back at 150 model turns or 300k tokens of context, whichever comes first.** The rule is the binding manifest's `delegated_session_bounds` row. *Why:* the 438- and 392-turn builders of AUD-015 and AUD-016 ran at peak contexts above 600k and were the three costliest agents in the window; the thresholds are a pilot to be measured, not a settled number.
- **DO enumerate the failure class after a bypass finding and prefer the invariant repair.** *Why:* AUD-015 spent four fix rounds finding one spelling of the DDL target per round.
- **DO re-review a remediation from a delta packet on a fresh Critic, and widen the attack on shared seams.** *Why:* the evidence persists in the packet, not in a session; a cold resumed session re-writes its whole history.
- **DO enforce the 2–3 round cycle cap, and never reset the count on a fresh session.** *Why:* AUD-015 reached fix round 4 and AUD-016 fix round 5, past the cap in `02-orchestrator.md`.
- **DO route a records-only remediation round to the mechanical gates plus a clerk-tier review.** *Why:* lifecycle rounds 4–5 and RP-64 rounds 3–5 were markdown-only, yet ran full frontier verification.
- **DO record per-agent usage (model id, turns, peak context, cache-read, cache-write and output tokens), and keep API-price estimates apart from the subscription meter.** *Why:* the 48 h tally is at API list prices, and the subscription meter's weighting is not documented, so the two numbers must not be summed or compared as one.
- **DO read the executor tier policy from the dated rulings, not from a single sentence.** *Why:* the 2026-09-20 "no Sonnet or Haiku in any role" sentence was superseded on 2026-10-07 and 2026-10-24, yet thirty-seven Haiku 5.5 clerks ran in the window under the 2026-10-24 ruling while the binding manifest still carried the old sentence.

## 2026-11-02 — one round: the domain table before the ruling

- **DO measure the oracle over the whole input domain before a fix is ruled or briefed.** *Why:* AUD-015 took five build and five verification rounds, AUD-016 five and five, and the fork's F-IDLESS unit six and four; each later round found a cell the ruling had inferred from the cells a verifier happened to find.
- **DO state a quantified clause as its domain table, and card every class outside the table at scoping time with its measured answer.** *Why:* "every spelling Spark refuses, RePark refuses" is a dialect property, not a property of one temp-view DML unit; as a universal it invited one new counterexample per round.
- **DO make the regression proof one table-driven test per public door, with hand-picked example pins as controls only.** *Why:* red-then-green on the cells found proves only those cells; Muse's 156-cell fork matrix and the 490-row AUD-015 matrix were discarded after the verdict instead of becoming the pin.
- **DO run both bound verifiers in parallel on the same head and the same table, and merge their findings by class before anything returns to the Actor.** *Why:* two verifiers with free choice of probes, run one after the other, each found its own edge, so each produced one new round by construction.
- **DO cap a unit at one build, one critique, one delta fix, one delta re-check, then park; a second critique that finds a class outside the table records the table as wrong and cards it.** *Why:* AUD-015 ran five build rounds, AUD-016 five and F-IDLESS six, and the rounds came from upstream of the builder. This supersedes the 2–3 round cap entry of 2026-11-02 above.
- **DO record a card as a ruling with a stated domain and severity reading, and narrow the clause text in the same commit.** *Why:* the round-4 verifier carded L10 and the round-5 verifier re-raised it as S1, because the clause still covered the class and each reading was right by its own text.
- **DO rule only from a table; the word "unmeasured" in a ledger or a verdict blocks a ruling on that cell.** *Why:* the fork's filter matrix was ruled from one unmeasured cell that the ledger named in plain words, and the orchestrator ruled ahead of two Spark measurements that took minutes each, paying a round each time.
- **DO enumerate a fix's rule and its neighbouring cases from the reference inventory before the fix is dispatched, and account for each of them before it closes.** *Why (owner ruling 2026-11-02, adopted with CORPUS-1 after RP-65):* the audit findings are read as five label families; the reference inventory lists a rule's neighbours before its fix is dispatched, instead of leaving them to later audit rounds. CORPUS-1 builds the inventory for the five families against pinned upstreams and pilots the hadoop-discovery family end to end; it fixes nothing. The gate does not change: a panic, a wrong read or a wrong write blocks the label whether or not an inventory listed it.

## 2026-11-18 — the overnight window

- **DO kill only processes you started, by their PID, never by a name pattern.** *Why:* on 2026-11-18 at about 23:43 UTC a lane's cleanup killed `bash ./run.sh` by pattern and took down another lane's cost series, whose runs 3 to 5 had to be re-run.
- **DO run an aggregate's cells at `target_partitions` 2, 4 and 8 on multi-file tables, 20 runs each, with the setting made before the table is read, in step 0 and verifier briefs alike.** *Why:* item 8 (Fable's recommendation, adopted): the lane's 16 cores hid a run-to-run total, since none of 401 queries varied there, and CI then found it.
- **DO keep a shared measure-lock hold to one command.** *Why:* an exclusive cost sample waits for every shared holder, and long shared holds on one lane starved the other lane's cost series for hours on 2026-11-18.

## 2026-11-14 — two agents at once, the usage-week tiers, and the RAM build limits

- **DO run at most two agents at once, of any tier.** Owner, 2026-11-14 about 20:15 UTC: "Okay lets
  scale back the number of lanes to just 2 when we have the opportunity, our burn rate is just a
  little high right now". Opus builders, Haiku or Muse clerks, verifiers and Fable consults all
  count; drain to two without killing running work, and start no second Opus builder while a
  verifier round is open. The cap has no review date and stands until the owner changes it (owner,
  2026-11-18, taking the default: "Defaults on  E, F and the integer card"). It supersedes the
  2026-10-22 two-lane entry and the owner's 2026-11-02 one-lane rule, which was never recorded
  here: "lets start consolidating the lanes back to 1 at a time when we can for now".
- **DO run clerks on Haiku 5.5 xhigh or Muse xhigh, verifiers on Muse 1.3 and builders on Opus 5.5
  high at the start of a usage week.** Owner, 2026-11-14 about 09:50 UTC: "Go with defaults and
  let's switch back off the opus clerk or verifiers since we're at the beginning of our usage week".
  The 2026-11-17 entry below overrides the builder and verifier tiers while the units it names are
  open.
- **DO NOT run a `--workspace` cargo test on the shared box; build with `CARGO_BUILD_JOBS=4`, take
  the shared link lock for every cargo or maturin step, and run facade suites at `-n 6`.** Owner,
  2026-11-14 about 14:45 UTC: "Okay our RAM usage is really high, lets see if scale things back".
  *Why:* one builder's whole-workspace test link ran about 60 linkers at about 3.3 GB each beside
  another lane's build: 93 GB of 125 GB used, plus 25 GB of swap. Lock order: the measure lock, the
  link lock, the lane's cargo lock, then the Spark slot.

## 2026-11-17 — Opus 5.5 xhigh builders and Opus 5.5 medium verifiers for the view-settings and decimal-sum fixes

- **DO build the view-settings fixes (the TEMP-VIEW-SESSION-SETTINGS-1 family) and the decimal `sum`
  overflow unit on Opus 5.5 at effort xhigh, and verify them on Opus 5.5 at effort medium, not Muse,
  until those units close.** Owner, 2026-11-17, evening: "dispatch Opus xhigh effort levels for
  these fixes, then use Opus 5.5 medium verifiers for the time and not muse, at least until these
  things are closed out". Verifiers here include step-0 critics. While those units are open the
  harness units of 2026-11-18 and 2026-11-19 also take Opus 5.5 medium verifiers, with Opus 5.5 high
  builders (the orchestrator's default, shown to the owner on 2026-11-19: "Yeah proceed"). Clerks
  are unchanged.

## 2026-11-18 — size baselines are ceilings; closed roadmap cards go to month sub-maps

- **DO treat a map size row as a ceiling.** Owner ruling of 2026-11-18, amending the 2026-10-29
  adoption of the map policy; the owner's reply to the plan that carried it: "I think that sounds
  great, great evaluation". The ruling text the owner saw: "Size baselines are ceilings: growth past
  the row fails, shrinkage passes, and rows are lowered only by a periodic clerk sweep. A unit adds
  or changes a map row only when it adds, removes or renames a file; unit claims live in the ledger
  and its sidecar." *Why:* 92 of the 130 commits after MAP-GOVERNANCE-1 (#1221) edited
  `scripts/check_map_size.py`, 87 of them only to lower rows (median 18 bytes), and a records PR
  that lowered one row ran the whole code roster, about 75 runner-minutes. The code change is
  harness item H-A, merged as #1374 on 2026-11-19. The clerk
  sweep runs at each release tag, in the same pass as the release section of `task/metrics.md` (the
  orchestrator's default, shown to the owner on 2026-11-19: "Yeah proceed").
- **DO move closed roadmap cards' rows to month sub-maps through a lifecycle `archive` verb, with
  the month maps exempt from the size ratchet.** Owner, 2026-11-18, taking the default:
  "Defaults on  E, F and the integer card". *Why:* `task/roadmap/mid-term/map.md` sits at its
  row and every records PR adds cards to it. The verb is harness item H-B, a small design unit.

## 2026-11-19 — harness items E to K, the doc ceilings, raw evidence and the metrics ledger

- **DO work harness items E to K after item A, in order.** Owner, 2026-11-19: "I approve". The plan
  is the Fable hand-off of 2026-11-18 and its 2026-11-19 addendum. No new review lane: LIGHT covers
  small reversible work.
- **DO hold `AGENTS.md` to a fixed 30,000-byte ceiling.** Owner, 2026-11-19: "Adopt them all".
  *Why:* the last three raises each set the ceiling to the file's new size to the byte, so every
  correction needed a second file in the diff. When the file is next within about 200 bytes of
  30,000, a clerk trims it before anything is added; the ceiling does not rise again without the
  owner. `STATUS.md` stays at 25,000 bytes and takes a compaction pass toward about 22,000; the
  other ceilings stay.
- **DO commit raw machine output over 100 KB gzipped.** Owner, 2026-11-19: "Adopt them all". It
  covers `.jsonl`, `.tsv`, `.json`, `.txt` and `.xml`; Markdown stays readable, and a summary that
  large is split. A file a test reads stays uncompressed until item H-F gives it a fixture home.
  Forward only: files already committed stay as they are. *Why:* at 100 KB the rule touches one file
  in seven under `task/wo` and covers 85 % of its bytes (159.6 of 187.4 MB on `0eea5cd6`). The rule
  lives in `task/wo/TEMPLATE.md`.
- **DO keep `task/metrics.md`, narrowed.** Owner, 2026-11-19: "Adopt them all". A section is owed at
  each incident retrospective (`coverage_misses`, `escaped_defects_by_origin`) and once per release
  tag (those two plus review rounds per unit, clerk-filed); the other ref-08 metrics are optional;
  one backfill section covers the escapes since v1.5.5. The binding manifest's
  `metrics_ledger_location` row holds the rule. The portable SEPMO canon (`SKILL.md`,
  `references/08-retrospective.md`) still calls the set of eight fixed; canon changes only at its
  master home, so this is a project deviation by owner ruling.

## 2026-11-19 (evening) — a unit may fix a map row it makes false; the lockstep warning covers added and renamed files

- **DO change a map row when your unit makes that row's statement false.** Owner, 2026-11-19 evening,
  verbatim: "The map-row ruling gains one clause: a unit may also change a row when the unit makes that
  row's statement false." It amends the 2026-11-18 entry above. *Why:* #1374 removed the exact-match
  rule and corrected the two map rows that stated it; the owner kept them ("Keep the two corrected map
  rows").
- **DO expect the map.md lockstep warning only for an added or renamed code file.** Owner, verbatim:
  "Lockstep warning: narrow to added and renamed files (--diff-filter=AR, both modes); deletions stay
  ignored (C-004)." *Why:* the 2026-11-18 ruling says a map row changes only when a file is added,
  removed or renamed, and a warning on every modified file told units to edit maps the ruling leaves
  alone. Files under `task/wo/` are skipped as well (harness item E, #1375).
- **DO NOT let an Anthropic model reword the `check-map-size` help text in the `Makefile`, the first
  line of the `scripts/check_map_size.py` docstring, or that docstring's rule numbering.** Owner,
  verbatim: "Makefile:430, check_map_size.py line 2 and the docstring's 1/3/4 numbering: a Muse clerk
  rewords them with the next non-Anthropic harness change." *Why:* Anthropic models never reword a
  comment, and those strings still say "exact-baseline".

## 2026-11-23 — no new map.md under task/wo

- **DO NOT create a `map.md` under `task/wo`** (a new work order carries none). The three items of the
  ruling: (1) no new `map.md` under `task/wo`; (2) delete the existing
  ones below each work order's top level, and repoint every link to a deleted map at the directory
  that held it; (3) fix the stale docstring in `scripts/sync_map_md.py`. Item 3 and the gate that keeps
  new maps out are the second commit of NO-MAPS-UNDER-TASK-WO-1. Owner ruling, 2026-11-23, verbatim:
  "Yes lets rule those out, delete the current ones and prevent new ones from arising right away".
- **Reading Fable flagged, adopted:** "the current ones" means the maps below a work order's top level,
  so `task/wo/map.md` and the 73 top-level work-order maps (`task/wo/<unit>/map.md`) stay.
- *Why (2026-11-23):* 256 of the 330 tracked `map.md` files under `task/wo` sat below a work order's
  top level, and 696 Markdown links pointed at them.

## 2026-11-25 — the lane kit and the v2 brief template

- **Owner ruling, 2026-11-25, verbatim:** "Go with your recommendations, write the hand-off". It adopts the v2 plan
  for briefs and lane tooling, with the hand-off's corrections. The decisions:

  | # | Decision | Ruled |
  |---|---|---|
  | 1 | Time `release-fast`, `ci` and full `release` once; then `release-fast` for step 0, Spark comparisons and verification, and `--profile ci` once at final HEAD | Yes |
  | 2 | A two-lane peak-RSS measurement of `cargo check` / clippy off `link.lock`, and of a locked linker | Measurement only; both stay under `link.lock` until the owner has seen the numbers |
  | 3 | Prove a clean-worktree diff-only touch once against a clean build; one full touch when a lane takes over a target; record the product tree | Yes |
  | 4 | One unattended facade run inside the builder; the lock-bound and `ci`-profile final gates run by the orchestrator after hand-back | Yes |
  | 5 | A small repository PR (`make ci-lane`, a duplicate-map-row check) | Yes, without the ambient-clock gate until its past catches are counted |
  | 6 | The orchestrator runs the plan | Yes, in waves: the kit, four measurements, a two-unit pilot, then the PR |
  | 7 | Where the kit lives | A shared lane-kit directory outside the repository, never a session scratchpad |
  | 8 | Who builds the kit | One Opus 5.5 xhigh builder, then one Opus 5.5 verifier, in one agent slot; the other slot keeps draining review rounds, and no new product builder starts until the kit is verified (amended the same day) |

- **DO keep the lock rules as they are until the measurements are in.** The 11-14 RAM ruling and the two-agent cap
  stand.
- **DO run cargo-backed gates per crate.** The repository's `rust-clippy`, `rust-panic-ban` and `rust-check` targets
  pass `--workspace`, so lane tooling reads their flags from the `Makefile` and substitutes `-p <crate>`.
- *Why (2026-11-25):* 18 of 20 PRs failed their first verification. Four builders stopped on the turn budget with
  their gates queued behind the shared build lock. Hand-copied gate text was wrong twice (`--lib`, and clippy without
  `-A clippy::disallowed_methods`).

## 2026-12-06 — a one-lane night: two failed verifications, a move, and the small contract

- **DO read the tier policy on the orchestrator card and the ceiling in the gate.** The 2026-09-23 entry's
  "tier policy in AGENTS.md Delegated work" and the 2026-11-19 entry's 30,000-byte ceiling are superseded: #1492
  moved the delegated-work rules to `.agents/roles/orchestrator.md` and lowered the `AGENTS.md` ceiling to 10,000.
- **DON'T route a statement by a list of shapes to decline.** #1484 re-plans a Spark `DELETE` or `UPDATE` predicate
  through DataFusion and declined the shapes found wrong. Two fresh verifiers each found new families (seven in
  all): a parse difference, a name-resolution difference, a mark join that is two-valued. A route over another
  engine's parser admits by a positive list of measured shapes, and its safety check fails closed when it cannot
  plan. *Why:* `identity_matches_spark` returned "matches" when its twin failed to plan.
- **DO measure a claim about scope before you write it.** The T-1 brief, PR body and squash message said `src/`
  holds product code only; `git ls-files crates/repark-spark/src | grep tests` shows 22 module-local test files.
  The squash message on main cannot be corrected.
- **DON'T write a banned attribution string anywhere in a branch, even to forbid it.** The pre-push hook scans
  `git log -p` of every commit being pushed, removed lines included. A line that names the strings blocks the
  push after a later commit removes it; the fix was one new commit with the same tree.
- **DO run a verifier's side findings on the released wheel.** #1484's second verifier filed a line "unlike
  Spark on main too". Measured on v1.5.8 and v1.5.9 it is a `DELETE` that empties a table
  (DML-SUBQUERY-ALIAS-SHADOW-1).
