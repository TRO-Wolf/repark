# Glue and S3 Tables on the local stand-in

Written December 22, 2026. Section 1 was measured before the stand-in was extended.

The Iceberg parity matrix runs on local catalogs. This document says what happens when the same cells
run through RePark's real Glue and S3 Tables clients against a small service on loopback, the *stand-in*
(`python/repark/tests/iceberg/`). It does not prove equality with Spark on AWS. Only the
`aws-acceptance` workflow measures AWS.

## 1. Before: the matrix on the stand-in of pull request #1657

Base commit `af4b486b4`, its `ci` profile wheel, all 963 cells, one session for each catalog. *Equal*
means the same answer as RePark on the local catalog: the same observations, or the same error type,
condition and text with ids and times masked. *Stopped* means that the stand-in lacks what the cell
needs.

| Catalog | Equal | Different | Stopped |
|---|---:|---:|---:|
| S3 Tables | 814 | 129 | 20 |
| Glue | 24 | 4 | 935 |

| Family | Cells | S3 Tables: equal, different, stopped | Glue: equal, different, stopped |
|---|---:|---|---|
| codec | 9 | 2, 7, 0 | 0, 0, 9 |
| ddl | 190 | 176, 9, 5 | 6, 0, 184 |
| deep | 42 | 42, 0, 0 | 0, 0, 42 |
| dfmerge | 8 | 8, 0, 0 | 0, 0, 8 |
| edge | 21 | 21, 0, 0 | 1, 0, 20 |
| extra | 26 | 24, 2, 0 | 0, 0, 26 |
| local | 67 | 9, 55, 3 | 0, 1, 66 |
| misc | 25 | 16, 9, 0 | 1, 0, 24 |
| proc | 118 | 90, 21, 7 | 2, 0, 116 |
| props | 98 | 92, 6, 0 | 10, 3, 85 |
| read | 141 | 130, 11, 0 | 0, 0, 141 |
| v3 | 54 | 51, 2, 1 | 0, 0, 54 |
| write | 164 | 153, 7, 4 | 4, 0, 160 |

What stopped a cell:

| Client | Sent | Answer of the stand-in | Cells |
|---|---|---|---:|
| S3 Tables | `RenameTable` (`PUT /tables/…/rename`) | not modelled | 3 |
| S3 Tables | `ListObjectsV2` | no `IsTruncated`: the storage client asks for the next page forever | 15 |
| S3 Tables | `PutObject` with `If-None-Match` | the condition is ignored | 2 |
| Glue | `GetDatabase` | no `LocationUri`: RePark refuses every create in the database | 911 |
| Glue | `CreateDatabase` | not modelled | 15 |
| Glue | `CreateTable` | not modelled | 3 |
| Glue | `DeleteTable` | not modelled | 1 |
| Glue | `ListObjectsV2` | as above | 5 |

A second Glue run put a `LocationUri` into the database by hand. It stopped at `CreateTable` in 919
cells, so the operations a Glue client sends after a create are only visible once the stand-in answers
it. Section 2 has the full list.

Two properties of the stand-in changed the measurement:

- Each reply left in two writes, headers and body. With the delayed acknowledgement of TCP that costs
  41 ms for each request. The measurement switched the delay off.
- The endless listing makes `REPLACE TABLE … AS SELECT` hang. The measurement closed the page and
  counted the cell as stopped.
