# v1.5.9 release notes (2026-12-06)

v1.5.9 is cut on the owner's word of 2026-12-06 ("merge the pair", then the release), under the owner's ruling of
2026-12-04 that it carries both `UPDATE` fixes of the G9 audit together or is not cut. The label
ICE-V2-FLAT-AWS-LABEL-1 is not part of this release: G5 and G6 run again on the release commit, G8 and the label PR
(G10, draft #1470) follow.

Every change on `origin/main` after the `v1.5.8` tag (`602eb6f71`), through `25b2a3940`: 5 commits, two of
them fixes. Each card holds the measured cells.

## Data-safety fixes

Both cards are rated S1 and blocked the label. Both are in v1.5.8 and earlier.

- **A copy-on-write `UPDATE` leaves the rows its `WHERE` does not select as they were (COW-UPDATE-UNMATCHED-1,
  #1485; G9-001 and G9-002 of the audit).** Input: an `UPDATE` on a copy-on-write table whose `SET` value has
  another type than the column. In each rewritten data file the unselected rows went through the same common type
  as the new values, so a `DECIMAL` whose scale the `SET` cut was rounded and a `STRING` set from a `DATE` was
  re-read as a date. Merge-on-read and `MERGE` were not affected. The new values now take the column types before
  the rows are joined.
- **The `UPDATE` store check judges every source it used to skip (STORE-STRING-ASSIGN-1, the `UPDATE` part, #1486;
  G9-003 of the audit).** Input: an `UPDATE` whose target is written `alias.col` or `table.col`, whose value names
  a mixed-case column, whose value is text going into a `DECIMAL`, or whose value has a type the check could not
  name (an interval, an array, `TIME` into a number). Main stored values Spark 4.1.2 refuses with
  `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`. The check now runs for those shapes on copy-on-write and
  merge-on-read tables. `TIME` into `STRING` is still stored, as Spark stores it.

## Refusals that are new and are not Spark's

Recorded as card lines under the owner's rule 3 of 2026-12-01; none is inside the label and none stores a value.

- **An interval-typed value into a `STRING` column is refused by `UPDATE`.** Spark stores an ANSI interval as text
  such as `INTERVAL '1' DAY`. v1.5.8 stored `1 days` on merge-on-read and refused on copy-on-write; v1.5.9 refuses
  on both. The refusal is by type, so it also applies when no row matches or the value is `NULL`, where Spark
  answers (six measured cells). The owner's workload holds no `UPDATE` with an interval source.
- **The refusal text names `"INTERVAL"` and `"ARRAY<BIGINT>"`** where Spark names `"INTERVAL DAY"` and
  `"ARRAY<INT>"`. The error class is Spark's.

Both are in the card: `cards-2026-11-29/store-string-assign-1-card-2026-11-29.md`, "Third verifier FAIL".

## No product change

One docs commit (#1482, v1.5.8 shipped), one test commit (#1483, the held-frame refill test keeps its first fill
alive) and one cards commit (#1487, the two cards the owner rated S1).

## Known issues carried to the next release

The open items in STATUS.md's "Known correctness issues", as the [v1.5.8 notes](v1-5-8-release-notes-2026-12-03.md)
list them, with these changes:

- COW-UPDATE-UNMATCHED-1 and G9-003 are fixed in this release.
- **`DATE` minus `DATE` is typed `BIGINT` (DATE-MINUS-DATE-TYPE-1, S1, not label-blocking; owner, 2026-12-06).**
  Spark types `INTERVAL DAY`, so a day count is stored into a numeric column where Spark refuses.
- **An `INSERT` of an array into a `STRING` column stores its text (INSERT-ARRAY-INTO-STRING-1, S1, not
  label-blocking; owner, 2026-12-06).** Spark refuses.
- `UPDATE` of a struct field from an interval, an array or `TIME` is not judged by the new check (head = main; the
  card's last line).
