# docs/corpus — CORPUS-1 reference corpus

The reference inventory for the five finding families of the v2-label audits, the measured pilot
for Hadoop metadata discovery, and the remaining-work estimate. Upstream sources are Apache Iceberg
`apache-iceberg-1.11.0` and Apache Spark `v4.1.2`; each file names its pinned paths and lines.
A dated file is not edited after filing; a later measurement is a new file.

| File | What it is |
|---|---|
| [discovery-inventory-2026-11-03.md](discovery-inventory-2026-11-03.md) | Family 1, Hadoop metadata discovery: the upstream tests, their RePark coverage and gaps, the axes. |
| [names-inventory-2026-11-03.md](names-inventory-2026-11-03.md) | Family 2, name resolution at the SQL door, beside the AUD-015 table. |
| [nested-inventory-2026-11-03.md](nested-inventory-2026-11-03.md) | Family 3, nested-type reader and expression shapes. |
| [deletes-inventory-2026-11-03.md](deletes-inventory-2026-11-03.md) | Family 4, delete files by format and evolution (Avro and ORC delete files excluded). |
| [commit-inventory-2026-11-03.md](commit-inventory-2026-11-03.md) | Family 5, a commit that succeeds while the door reports failure. |
| [commit-rule-2026-11-04.md](commit-rule-2026-11-04.md) | Family 5's rule: the per-head command-result contract, Hadoop rename and hint, commit-state unknown, with citations; the fault-cell summary and defect groups. |
| [commit-cells-2026-11-04.jsonl](commit-cells-2026-11-04.jsonl) | Family 5's 364 fault-injection cells in the AUD-015 schema: 12 heads, 7 failure points, both doors, memory and `type=hadoop`. |
| [hadoop-discovery-rule-2026-11-03.md](hadoop-discovery-rule-2026-11-03.md) | The pilot's rule: Java's hint read, listing fallback, name forms and cleanup, with line citations. |
| [hadoop-discovery-cells-2026-11-03.jsonl](hadoop-discovery-cells-2026-11-03.jsonl) | The pilot's measured cells in the AUD-015 table schema, Spark 4.1.2 against RePark. |
| [nested-rule-2026-11-03.md](nested-rule-2026-11-03.md) | Family 3's rule: projection by field id, nested evolution, Spark access semantics; the summary and defect groups. |
| [nested-cells-2026-11-03.jsonl](nested-cells-2026-11-03.jsonl) | Family 3's measured cells in the AUD-015 schema: constructed tables by type, format and step, and expressions. |
| [deletes-rule-2026-11-03.md](deletes-rule-2026-11-03.md) | Family 4's rule with line citations (sequence numbers, position, equality and v3 deletion-vector deletes, six evolution steps) and the measured summary. |
| [deletes-cells-2026-11-03.jsonl](deletes-cells-2026-11-03.jsonl) | Family 4's 6464 measured cells in the AUD-015 table schema, Parquet delete files only, Spark 4.1.2 against RePark. |
| [deletes-special-values-cells-2026-11-08.jsonl](deletes-special-values-cells-2026-11-08.jsonl) | Family 4's special-values row (EMPTY-DML-SHARED-GUARD-1): the 150 Step 0.3 empty-DML lines on the native and facade doors over v2-cow, v2-mor and v3, with the uuid cells; measured Spark 4.1.2 answers against RePark `main` `fdc61f26`. Its paragraph is in the rule. |
| [names-rule-2026-11-03.md](names-rule-2026-11-03.md) | Family 2's rule: temp-view precedence, `IDENTIFIER()`, the double-quoted config, listing heads, with citations and the cell summary. |
| [names-cells-2026-11-03.jsonl](names-cells-2026-11-03.jsonl) | Family 2's measured cells from the Spark golden files, facade and native door, Spark 4.1.2 against RePark. |
| [hadoop-discovery-repark-goldens-2026-11-13.jsonl](hadoop-discovery-repark-goldens-2026-11-13.jsonl) | CORPUS-CHECKER-REPAIR-1's goldens for the pilot's 2534 declared-divergence rows: RePark's exact class and text (or rows) per row with its card (D4, D5, D7, D8, the C-005 checksum controls), measured at `168dd934`; read by the hadoop corpus checkers in repark-core and repark-spark. 63 of the 84 catalog rows (D8) left on 2026-12-22, because RePark now answers them as Spark does. The other 21 are `SHOW TABLES IN` on the stock native door, which has no such statement. |
| [remaining-work-estimate-2026-11-03.md](remaining-work-estimate-2026-11-03.md) | Cells to build per family, hours from the pilot, defects found, a date range. |
| [v2-label-supported-behaviour-draft-2026-11-03.md](v2-label-supported-behaviour-draft-2026-11-03.md) | Draft of the v2 label's supported behaviours, evidence and exclusions. |
| [reaudit-cells-2026-11-05.jsonl](reaudit-cells-2026-11-05.jsonl) | The format-v2 label re-audit's 450 measured cells (ICE-V2-LABEL-REAUDIT-1, 2026-11-05) in the AUD-015 schema with a `family` field: Spark 4.1.2 with Iceberg 1.11.0 against RePark at `dd9298b0`, all five families, both doors. Warehouse paths are scrubbed to a placeholder. Its report is [the audit](../audits/iceberg-v2-label-corpus-audit-2026-11-05.md). |
