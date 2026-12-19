# Hand-off to the next orchestrator — Iceberg format-v2 label closeout, 2026-11-07 (~15:00 UTC)

## 1. Where main stands

- **Merged this cycle (all with records):** HADOOP-DISCOVERY-RULE-1 (#1250, #1251), the five-family corpus
  (#1252 to #1255), MAP-KEY-ALTER-1 (#1256), SUBSCRIPT-DOT-ACCESS-1 (#1259, #1260), STAGED-PUBLISH-CLEANUP-1
  (#1261, #1262), the label text (#1263), the audit records (#1265), DQ-IDENTIFIERS-CONFIG-REFUSE-1 (#1266,
  #1268).
- **The label** (`docs/spark-sql-iceberg-parity.md`, "Format-v2 label: supported behaviour (2026-11-05)"): status
  PROPOSED for PRODUCTION, maturity WITHDRAWN (ledger C-072) until the re-audit re-dates it. The 2026-11-05
  corpus audit's verdict is LABEL DOES NOT STAND (ice-v2-label-1 ledger C-097). Of its five findings: AUD-021 fixed
  (#1266, C-098 closed); AUD-022 and AUD-023 are on PR #1267 (C-099 open); AUD-024 NaN under Iceberg scan filters is
  a kept divergence by the owner's ruling (C-114); AUD-025 is unit 3, not started.
- **Corpus:** `docs/corpus/` holds the five families (discovery 3904, names 2362, nested 2973, delete files 6464,
  commit 364 cells) plus the 450 re-audit cells, and on #1267 the 1031-cell struct-domain table
  (`python/repark/tests/sql/data/struct_domain_cells.jsonl`, generator and driver beside it).

## 2. In flight: PR #1267, PAUSED at `8e929978`

- **History.** Round 1: both verifiers FAIL on the DataFrame Column-index subscript answering null under ANSI
  (reproduced); the pre-existing `struct(...)` naming wrong write folded into delta 1. Round 2 (`df0cf3aa`): Muse
  PASS, Opus FAIL on the string-subscript naming arm, a struct-comparison regression and DataFrame `F.struct`
  naming. Delta 2 (`66ecb273`, owner cap exception): Muse PASS, Opus FAIL on MERGE seats skipping the naming pass
  and the positional rename stopping at arrays. Delta 3 (`8e929978`, owner "go with option 2"): the measured
  struct-domain table first (1031 cells, 21 seats), one naming entry point in the SQL router, a pairing rule that
  recurses into lists and maps, a duplicate-name expression planner, and an empty-input DELETE/UPDATE guard; Muse
  PASS (all five claims), Opus FAIL. Every finding of every round was reproduced by the orchestrator.
- **Proven on the branch:** ANSI out-of-range subscript raises on both doors for literal and Column indexes;
  `F.get`, `try_element_at` and ANSI off answer null; `struct(...)` names fields as Spark does on both doors;
  duplicate-field lookups refuse with nothing written; structs pair by position (including arrays, maps and
  MERGE) with the measured field-type rule; the duplicate-name comparison fold; a null-struct DELETE writes
  nothing. Against the table: 988 of 1031 cells equal, 2 wrong writes left and both are Spark's own internal
  error on an Iceberg struct literal (oracle defect), every other differing cell reasoned in the pins.
- **Open (round 4, reproduced):** F9, DataFrame string expressions (`filter(str)`, `where(str)`, `F.expr`) bypass
  the naming pass, whose only call site is the SQL router, so mismatched structs pair there and `insertInto` or an
  overwrite writes where Spark refuses (pre-existing on main; the fix is the same call in the DataFrame
  expression-string path). F10, the duplicate-name planner covers binary comparisons only; `IN`, `NOT IN` and
  `isin` with duplicate-name struct operands that need widening reach DataFusion's duplicate-name assertion, a
  caught panic on dev and CI wheels and an ordinary answer on the release wheel, where the assertion is compiled
  out. Cards C1 to C15 plus the builder's three (DataFrame `F.struct` over a map value by string key; Spark's
  mismatch text rendering; the facade cast-type parser has no struct types) are listed in the PR comments and in
  the pause memory file.
- **The owner's condition (2026-11-06):** one more failure pauses the unit for a reorganisation after the usage
  reset. The pause is in force: no delta 4, no new lane. The reorganisation proposal is in
  `ansisub-pause-2026-11-07.md` (memory) and reproduced in §3.

## 3. The queue, in order

1. **The owner's reorganisation choice for #1267.** Proposal: extend the struct table with a door axis (SQL,
   DataFrame typed API, DataFrame string expressions) and cross duplicate names with every operator (`=`, `<=>`,
   `!=`, `<`, `IN`, `NOT IN`, `isin`, `IN (subquery)`) and every DML seat, re-measure on Spark; one naming entry
   point shared by the SQL router and the DataFrame expression-string path, with a unit test asserting both call
   sites; the duplicate-name planner generalised to `InList` and `InSubquery`; the Rust table test run under the
   release profile as well as dev, pins failing any panic on either; then one re-check round, Muse first, Opus on
   a Muse PASS. A further failure parks the unit and the label waits for v1.5.7. Alternative: close unit 2 on the
   ANSI subscript half (proven in every round) and move the struct domain to its own unit from main carrying the
   branch's commits. Both are the owner's call.
2. **The unit-2 records clerk** after #1267 merges (Haiku 5.5 xhigh): the ledger over the rounds, the card
   closure, one residue card for the fifteen-plus cards, the C-099 closure line in the staging ledger, the label
   section's dated line, and two owed doc lines (the ANSI sentence in `docs/guide/session-and-conf.md`; the
   label section's double-quoted-identifiers exclusion row, which still reads the pre-audit "a card, not a wrong
   write" and needs a dated correction citing #1266).
3. **Unit 3, CTAS-QUERY-FAILURE-CLEANUP-1** (AUD-025: a CTAS whose query fails leaves a metadata file and RePark's
   path read answers an empty table where Spark refuses). Card
   `task/roadmap/mid-term/ctas-query-failure-cleanup-1-card-2026-11-05.md`; branch from main; one Opus 5.5 lane.
4. **The narrow second re-audit** (the five findings plus DML-reach probes on their classes), then the records
   pass that re-dates the label (status PRODUCTION, maturity line), then **v1.5.6** (the v2 label only).
5. Dependabot PRs #1264 and #1240 and the older parked product PRs (#1071, #1048, #1038, #1037, #1014, #1011,
6. **2026-11-09, STRUCT-COMPARE-BY-POSITION-1 (S1, wrong write; ledger C-116).** Queued after unit C's Opus re-check, ruled 2026-11-09. Card: `task/roadmap/mid-term/struct-compare-by-position-1-card-2026-11-09.md`; the measured table is section 1 of the Fable evaluation of 2026-11-09. Not dispatched.
   #1000) are untouched by this cycle and keep their earlier rulings.

## 5. Open questions for the owner (ask in plain text; do not block on them)

1. Which reorganisation for #1267: the complete-table delta 4 on the branch, or the split into an ANSI-only
   close and a new struct-domain unit?
2. Does unit 3 start before or after #1267 resolves, given one lane at a time?
3. Are the fifteen-plus unit-2 cards accepted as one residue card, or do any of them block the label (none is a
   wrong write; two are refusals of statements Spark answers in DML)?
4. v1.5.6 timing once the re-audit passes.

- **Reboot record (2026-11-08):** the 2026-11-07 reboot erased every session scratch tree this hand-off cites (lane and verifier clones, briefs, verdicts, probe directories); the branch `fix/ansi-subscript-and-ambiguous-field-1` at `8e929978` and the PR comments hold the record.
