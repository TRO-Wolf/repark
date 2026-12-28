# Agent decisions, older rows

Rows that left the table of [STATUS.md](../../STATUS.md#agent-decisions), which keeps the last ten.
The newest are at the bottom.

| Date | Decision | Rule used | To undo |
|---|---|---|---|
| Dec 24 | #1711 merged with ten of 78 limited statements 0.6 to 10.7 ms slower, by the best of three rounds, and 53 faster. The repair is card ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1; the Iceberg unit that started on Dec 24 has it. | The order of work inside an adopted program. | Revert `0333c31d4`. |
| Dec 24 | The stand-in assumptions leg records a read of its own that gets no answer in four attempts as "not learned" and stays green; the first line of its summary names the fact (#1713). | Tests are an agent's; a red AWS run is not started again. | `_signed_get_table.py` and `_stand_in_answers.py` of that leg. |
| Dec 24 | Two sentences of "Who decides" differ from the approved text, and both are narrower. "Ask only where this section says so" reads "Ask about what is the owner's, and about anything this section does not name". The 3 % trade is "measured and bounded as the performance posture says". | The proposal's own explanation: what the list does not name stays a question to the owner. A card's lower ceiling is a filed rule. | Restore the two approved sentences. |
| Dec 24 | Rule `refilling_frame_rescan` (#1719), before `scalar_nullable`: no stale rows stay after an empty RANGE frame beside the row; an inexact state restarts once no value is left; F2, O5 stay. Price by its third review, against `staging`'s release build: 1.03 to 1.04 without a restart, 1.06 with a FILTER; 1.08 to 1.12 with a restart; accepted on 25 December. The restart moves F2's rows: in one cell 6 off Spark and 1,840 onto it. | The fix of a measured defect: wrong stored data. | Revert #1719's commits; queries and INSERT, CTAS and MERGE get the stale rows back. |
| Dec 24 | `AGENTS.md` states the title rule and the rule on naming another project's issue. | Writing a rule the owner has stated into the documents. | Delete the two sentences. |
| Dec 24 | The hash join's dynamic filter is off in every session (#1714). Over Parquet files it dropped NULL keys of `INTERSECT`, `EXCEPT` and null-safe joins, and an INSERT stored the result. Price: a join that pruned a 60-million-row file sorted by its key reads 232 MB where it read 4, in 0.19 to 0.28 seconds where it took 0.05; TPC-H takes the same time, and its query 18 reads 376 to 556 MB where it read 279. | The fix of a measured defect: wrong stored data. | Revert `72c87ec10`; a session opts in with `datafusion.optimizer.enable_join_dynamic_filter_pushdown`. |

Up: [map.md](map.md).
