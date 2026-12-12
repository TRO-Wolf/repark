# SHOW-TBLPROPERTIES-DERIVED-ROWS-1 — SHOW TBLPROPERTIES omits two rows that Spark shows after a sort order and identifier fields are set

**Rating: S3 (owner, 2026-12-12, "Go with recommendations", where the recommendation was S3).**

**Date:** 2026-12-11. **Filed by:** the records clerk (`claude-haiku-5-5`).
**Source:** the 2026-12-11 MOR append measurement, file `ready.md`, finding 3, cells 3-v2-sorted-* and 7-*. The package built from `main` at `a93d0bedc`; Spark 4.1.2 with the Iceberg 1.11.0 runtime; a local hadoop catalog.

**Status:** filed 2026-12-11; not dispatched. The registry row D-SHOW-TBLPROPERTIES does not list these rows.

**Severity: S3.** A read-side gap. The metadata on disk is equal.

## Finding

This gap is not caused by the append. It shows on the copy RePark appended to and on Spark's control copy, while the metadata on disk is equal in both.

`SHOW TBLPROPERTIES hc.ns.t` on RePark omits two rows that Spark shows:

- the `sort-order` row (`id ASC NULLS FIRST`), after `ALTER TABLE hc.ns.t WRITE ORDERED BY id`;
- the `identifier-fields` row (`[id]`), after `ALTER TABLE hc.ns.t SET IDENTIFIER FIELDS id`.

## Statement that reproduces it

1. Create an Iceberg table on the local hadoop catalog. Format v2 was measured in cells 3-v2-sorted-sql, 3-v2-sorted-df and 7-v2-props-sql; format v3 in cell 7-v3-props-select.
2. Run `ALTER TABLE hc.ns.t WRITE ORDERED BY id`, then `SHOW TBLPROPERTIES hc.ns.t`.
3. Run `ALTER TABLE hc.ns.t SET IDENTIFIER FIELDS id`, then `SHOW TBLPROPERTIES hc.ns.t`.

## Both engines' answers

| Row | RePark | Spark (control) |
|---|---|---|
| `sort-order` = `id ASC NULLS FIRST` | omitted | shown |
| `identifier-fields` = `[id]` | omitted | shown |
| Metadata on disk (properties, schema, sort order, identifier ids) | equal | equal |

## What is not known

- Only these two derived rows were measured. Whether RePark omits other rows that Spark derives was not measured.
- Glue, S3 Tables and REST were not measured. The local hadoop catalog is the only one covered.
- The cause was not diagnosed. The measurement shows that the rows are missing from the read, not why.

Up: [map.md](map.md).
