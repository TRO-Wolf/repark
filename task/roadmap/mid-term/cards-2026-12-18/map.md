# map — task/roadmap/mid-term/cards-2026-12-18/

Fourteen cards filed 2026-12-18, from the two safety fixes of 2026-12-17, the read-only measure of 2026-12-17 and unit WR2; rated by the owner on 2026-12-17 and 2026-12-18.

## Cards

- [EXISTS-OVER-AGGREGATE-1](exists-over-aggregate-1-card-2026-12-18.md) (S0, owner 2026-12-17) — `EXISTS` or `IN` over a correlated aggregate with no GROUP BY answered and stored wrong rows; contained by #1618.
- [GROUP-BY-MODIFIER-DROP-1](group-by-modifier-drop-1-card-2026-12-18.md) (S0, owner 2026-12-17) — `WITH ROLLUP` and `WITH CUBE` lost their modifier; fixed by #1619 and #1620.
- [TABLESAMPLE-DROP-1](tablesample-drop-1-card-2026-12-18.md) (S0, owner 2026-12-18) — `TABLESAMPLE` is dropped in silence; in the containment unit CONT1.
- [STRUCT-MINMAX-NULL-ORDER-1](struct-minmax-null-order-1-card-2026-12-18.md) (S1, owner 2026-12-18) — `min` and `max` over a struct or an array order a NULL inside it as the largest value.
- [ARRAY-REMOVE-FIRST-ONLY-1](array-remove-first-only-1-card-2026-12-18.md) (S1, owner 2026-12-18) — `array_remove` removes only the first matching element.
- [DATAFRAME-GROUPING-SET-KEY-NAME-1](dataframe-grouping-set-key-name-1-card-2026-12-18.md) (S1, owner 2026-12-18) — DataFrame `rollup`, `cube` and `groupingSets` named their key columns unlike Spark; fixed by #1620.
- [DATAFRAME-GROUPINGSETS-SIGNATURE-1](dataframe-groupingsets-signature-1-card-2026-12-18.md) (S2, owner 2026-12-18) — DataFrame `groupingSets` takes another call form than Spark's.
- [CAST-ARRAY-NULL-TEXT-1](cast-array-null-text-1-card-2026-12-18.md) (S2, owner 2026-12-18) — an array with a NULL element cast to STRING shows the NULL as nothing.
- [TRY-CAST-NTZ-SINGLE-DIGIT-1](try-cast-ntz-single-digit-1-card-2026-12-18.md) (S2, owner 2026-12-18) — `TRY_CAST` of a text with a one-digit hour to TIMESTAMP_NTZ is NULL.
- [ORDER-BY-GROUPING-SET-ACCEPT-1](order-by-grouping-set-accept-1-card-2026-12-18.md) (S3, owner 2026-12-18) — ORDER BY over a grouping set answers where Spark refuses; a known limit of v1.5.12.
- [ARRAYS-OVERLAP-EMPTY-1](arrays-overlap-empty-1-card-2026-12-18.md) (S3, owner 2026-12-18) — `arrays_overlap` of an empty array and an array with a NULL is NULL.
- [SPARK-RAISES-REPARK-ANSWERS-1](spark-raises-repark-answers-1-card-2026-12-18.md) (S3, owner 2026-12-18) — nine statements RePark answers where Spark raises.
- [CSV-QUOTED-NEWLINE-DEFAULT-1](csv-quoted-newline-default-1-card-2026-12-18.md) (not rated) — a quoted field that holds a newline is one row on RePark and two on Spark.
- [TIMESTAMP-FUNCTION-NULLS-1](timestamp-function-nulls-1-card-2026-12-18.md) (not rated) — two timestamp functions answer NULL where Spark has a value.

Up: [../map.md](../map.md).
