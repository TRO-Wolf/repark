# Card STORE-STRING-ASSIGN-1: `INSERT … VALUES` stores a date text into a `DATE` column where Spark refuses

**Date:** 2026-11-29. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's word of 2026-11-29, verbatim: "Whether this is already on a card: main stores `INSERT INTO t VALUES (9, '2024-06-15')` into a DATE column where Spark refuses with CANNOT_SAFELY_CAST. If it is not, card it and ask me the rating."

**Status:** filed 2026-11-29, not dispatched.

**Rating:** the owner's to give (asked 2026-11-29). No severity is written on this card.

## History

The id was named on 2026-09-29 as the v1.5.2 card owning "STRING into DATE/numeric through VALUES and writers stores where Spark refuses" ([release-diff-1-5-1-pre-existing.md](../release-diff-1-5-1-pre-existing.md) row PE-14, S2 there; the archived ledger row R-STN-10 in [2026-10-30-store-ts-to-numeric-1-ledger.md](../../../ledgers/archive/2026-10/2026-10-30-store-ts-to-numeric-1-ledger.md)). No card file and no map row were filed.

The INT slice (`VALUES (1, '42')` into an INT column) is a row of [STRING-CAST-SILENT-1](../string-cast-silent-1-card-2026-11-16.md), added 2026-11-23.

## Measured

Measured 2026-11-29 on main `862d7155a` and Spark 4.1.2 with Iceberg 1.11.0, New York session, built `TIMESTAMP_LTZ`, an Iceberg table `(id INT, d DATE)`, each cell in a fresh table and read back, ANSI on and off alike:

| cell | Spark | main |
|---|---|---|
| `INSERT INTO t VALUES (9, '2024-06-15')` | refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`, nothing stored | stores `(9, 2024-06-15)` |
| `INSERT INTO t VALUES (9, '2024-06-15 12:34')` | refuses `CANNOT_SAFELY_CAST` | refuses (`simplify_expressions` failed), nothing stored |
| `INSERT INTO t VALUES (9, 'x')` | refuses `CANNOT_SAFELY_CAST` | refuses (`simplify_expressions` failed), nothing stored |
| `INSERT INTO t SELECT 9, '2024-06-15'` | refuses `CANNOT_SAFELY_CAST` | refuses (`repark_insert_store_assignment`), nothing stored |
| `INSERT INTO t VALUES (9, DATE'2024-06-15')` | stores | stores |

Only the `VALUES` door with a text that main's cast parses stores; the stored value is the text's date. The divergence is a store where Spark refuses.

## Not measured

Other target types through `VALUES` (BOOLEAN, DECIMAL, TIMESTAMP, and numeric types other than INT), the DataFrame writers, `MERGE` and `UPDATE`.

## Related

DATE-STRING-PARSE-1 (#1449) keeps main's `VALUES` cast, so its head refuses `VALUES (9, '2024-06-15 12:34')` as main does.