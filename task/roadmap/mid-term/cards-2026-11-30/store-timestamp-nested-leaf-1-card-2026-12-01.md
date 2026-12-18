# Card STORE-TIMESTAMP-NESTED-LEAF-1: a TIMESTAMP nested in a struct, array or map stores the UTC value into a DATE or STRING field

**Date:** 2026-12-01. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-12-01.

**Status:** filed 2026-12-01, not dispatched.

**Status 2026-12-18:** fixed by #1625 (unit CONT1). A TIMESTAMP nested in a struct, an array or a map, bound for a
DATE or STRING field, stores Spark's session-zone value on every write kind measured.

**Rating:** S1, not label-blocking: the label covers scalar columns. The owner's words, verbatim (item 3):

> 3. Nested timestamp leaves into DATE/STRING: S1, not label-blocking (the
>    label covers scalar columns), its own card, not dispatched.

**Rating 2026-12-18:** S0 (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). In the
containment unit CONT1. Reach, measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator: reproduced for a struct field written by INSERT
OVERWRITE or a MERGE insert in New York, Los Angeles and Kolkata sessions; INSERT INTO and top-level DATE and
STRING columns equal Spark; in UTC the stored text still differs in form. Arrays and maps were not rerun.

## Divergence

A `TIMESTAMP` nested in a struct, array or map and bound for a `DATE` or `STRING` field stores the UTC day, or
ISO-8601 UTC text such as `{2024-06-16T03:59:59.999999Z}`, where Spark stores the session-zone value
(`{2024-06-15 23:59:59.999999}`). From a `TIMESTAMP_NTZ` source into `STRING`, the stored text is the wall in ISO
`T` form with no `Z` (`{2024-06-15T23:59:59.999999}`), where Spark stores the same wall with a space. It happens on
`INSERT OVERWRITE` and `MERGE` insert, and on `INSERT INTO` for `TIMESTAMP_NTZ` into `STRING` (in sessions built
with `TIMESTAMP_NTZ`). It is a silent wrong store.

## Measured

162 cells of the STORE-TIMESTAMP-UTC-1 verifier's grid (New York, Tokyo, UTC, Kolkata and Sao Paulo sessions), main
`9a01c613e` and the STORE-TIMESTAMP-UTC-1 head `8ec94c4be` alike, against Spark 4.1.2 with Iceberg 1.11.0, measured
2026-12-01. STORE-TIMESTAMP-UTC-1 (#1457, merged as `4384b6e44`) fixed the top-level column and left these
unchanged, because its seat is scalar.

## Related

- [STORE-TIMESTAMP-UTC-1](store-timestamp-utc-1-card-2026-11-30.md), "What stays".
- [ICE-NTZ-NESTED-WALL-1](../ice-ntz-nested-wall-1-card-2026-10-10.md) and
  [WRITE-NTZ-TO-LTZ-NESTED-1](../write-ntz-to-ltz-nested-1-card-2026-10-22.md): other nested timestamp stores.

Up: [map.md](map.md).
