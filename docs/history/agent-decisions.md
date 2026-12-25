# Agent decisions, older rows

Rows that left the table of [STATUS.md](../../STATUS.md#agent-decisions), which keeps the last ten.
The newest are at the bottom.

| Date | Decision | Rule used | To undo |
|---|---|---|---|
| Dec 24 | #1711 merged with ten of 78 limited statements 0.6 to 10.7 ms slower, by the best of three rounds, and 53 faster. The repair is card ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1; the Iceberg unit that started on Dec 24 has it. | The order of work inside an adopted program. | Revert `0333c31d4`. |
| Dec 24 | The stand-in assumptions leg records a read of its own that gets no answer in four attempts as "not learned" and stays green; the first line of its summary names the fact (#1713). | Tests are an agent's; a red AWS run is not started again. | `_signed_get_table.py` and `_stand_in_answers.py` of that leg. |

Up: [map.md](map.md).
