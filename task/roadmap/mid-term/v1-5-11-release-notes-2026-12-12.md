# v1.5.11 release notes (2026-12-12)

v1.5.11 is cut on the owner's word of 2026-12-12 ("Go with recommendations", where the first recommendation was to
cut it). It is a dependency patch: RePark's own code is the same as in v1.5.10, and the wheel builds against newer
patch versions of eight dependencies. The reason is two RustSec advisories against `serde_json` 1.0.154, the
version v1.5.10 ships. The label ICE-V2-FLAT-AWS-LABEL-1 is not part of this release.

Every change on `origin/main` after the `v1.5.10` tag (`a1252dd86`): the dependency updates below; RePark's own
query engine (19 workspace crates that no wheel crate depends on yet, so the wheel does not contain them); CI, test
and documentation changes. No file under `python/repark/src` changed, and the one change under a wheel crate's
`src` (`repark-core/src/text_partition_fallback.rs`) is inside its test module.

## Security

- **`serde_json` 1.0.154 to 1.0.157 (#1515).** Fixes two advisories published on 2026-12-07:
  - RUSTSEC-2026-0650: a crafted input that uses the private `RawValue` token gets past the nesting limit of 128
    and can overflow the stack.
  - RUSTSEC-2026-0649: a `RawValue` deserialized from a `Map<String, Value>` that holds untrusted data can come
    out holding content that is not one valid JSON value.

  No RePark source names `RawValue`. Whether a RePark path can reach either advisory was not measured; the fixed
  version is shipped either way.

## Dependency patch versions

| Package | v1.5.10 | v1.5.11 | Pull request |
|---|---|---|---|
| `serde_json` | 1.0.154 | 1.0.157 | #1515 |
| `serde`, `serde_core`, `serde_derive` | 1.0.229 | 1.0.230 | #1535 |
| `rustls` | 0.23.46 | 0.23.47 | #1579 |
| `regex` (with `regex-automata` 0.4.19 and `regex-syntax` 0.8.12) | 1.13.1 | 1.13.2 | #1579 |
| `bytes` | 1.12.1 | 1.12.2 | #1579 |
| `uuid` | 1.29.0 | 1.29.3 | #1579 |
| `flate2` | 1.1.10 | 1.1.11 | #1579 |

No package is added to or removed from the lockfile apart from the workspace's own crates. No manifest asks for a
new version range.

## Qualification

The [record](v1-5-11-qualification-record.md) holds the measurements on the release candidate: the facade suite,
the workload replay, the Spark-door scoreboard and the Iceberg parity matrix, each against its last run.

## Carried from v1.5.10

Every known correctness issue and every card listed in the v1.5.10 notes is unchanged. Three cards were rated on
2026-12-12: REF-RETENTION-DROPPED-ON-APPEND-1 (S2, its fix funded), STALE-HADOOP-APPEND-NO-REBASE-1 (S2) and
SHOW-TBLPROPERTIES-DERIVED-ROWS-1 (S3). None is fixed in this release.

Up: [map.md](map.md).
