#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Iterable, Sequence
from functools import cache
from typing import NamedTuple

import check_crate_dag


class Job(NamedTuple):
    """One classifier output, the path globs it reads, and the globs it skips among them."""

    output: str
    reads: tuple[str, ...]
    skips: tuple[str, ...] = ()


EVERY_JOB: tuple[str, ...] = (
    "scripts/ci_path_filter.py",
    "scripts/ci_build_metrics.py",
    "scripts/ci_rust_cache.py",
    ".github/actions/rust-cache/**",
    ".gitattributes",
)

RUST_BUILD: tuple[str, ...] = (
    "crates/**",
    "vendor/iceberg-rust/**",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    ".cargo/config.toml",
)

BUILT_BY_SHIPPING_CRATES: frozenset[str] = frozenset(
    (
        "repark-analyzer",
        "repark-bridge-datafusion",
        "repark-conf",
        "repark-connector-api",
        "repark-error",
        "repark-fn-aggregate",
        "repark-fn-cast",
        "repark-fn-datetime",
        "repark-fn-nested",
        "repark-fn-numeric",
        "repark-fn-semi",
        "repark-fn-string",
        "repark-function-api",
        "repark-parser-spark",
        "repark-plan-logical",
        "repark-plan-spec",
        "repark-semantics-spark",
        "repark-testkit",
        "repark-types",
    )
)

ENGINE_CRATES: tuple[str, ...] = tuple(
    f"crates/{name}/**" for name in check_crate_dag.engine_packages()
)

ENGINE_ONLY: tuple[str, ...] = tuple(
    f"crates/{name}/**"
    for name in check_crate_dag.engine_packages()
    if name not in BUILT_BY_SHIPPING_CRATES
)

RUST_READS: tuple[str, ...] = (
    "docs/corpus/commit-cells-2026-11-04.jsonl",
    "docs/corpus/hadoop-discovery-cells-2026-11-03.jsonl",
    "docs/corpus/hadoop-discovery-repark-goldens-2026-11-13.jsonl",
    "docs/corpus/nested-cells-2026-11-03.jsonl",
    "docs/examples/config/**",
    "docs/spark-sql-iceberg-parity.md",
    "task/todo.md",
    "task/ledgers/**/*v3-4-serve-lineage-columns-ledger.md",
    "python/repark-parity/fixtures/torture/data/ice_nested_evo_1/oracle.json",
    "python/repark-parity/fixtures/torture/data/ice_occ_scoped_1/**",
    "python/repark-parity/tests/live_spark/c3_stride_grid.txt",
    "python/repark/tests/iceberg/test_v3_cow_dml.py",
    "python/repark/tests/sql/data/struct_compare_by_position_cells.jsonl",
    "python/repark/tests/sql/data/struct_compare_seat_family_cells.jsonl",
    "python/repark/tests/writes/ice_merge_append_1_truth.json",
    "python/repark/tests/writes/u8_write_sql_nested_spark_oracle.json",
    "python/repark/tests/writes/u8_write_sql_spark_oracle.json",
)

JOBS: tuple[Job, ...] = (
    Job(
        "rust",
        (
            *RUST_BUILD,
            "clippy.toml",
            "rustfmt.toml",
            ".config/nextest.toml",
            "Makefile",
            "scripts/check_matrix_test_liveness.py",
            "scripts/check_matrix_test_liveness.sh",
            "scripts/run_doctests.py",
            "scripts/ci_artifact_fetch.py",
            "scripts/ci_rust_reads.py",
            "scripts/ci_strip_tests.py",
            "scripts/check_ci_path_filter.py",
            "scripts/crate_metadata.py",
            ".github/workflows/ci.yml",
            ".github/workflows/cache-warm.yml",
            "scripts/check_crate_dag.py",
        ),
        ENGINE_ONLY,
    ),
    Job("rust_reads", RUST_READS),
    Job(
        "python_wheel",
        (
            *RUST_BUILD,
            "python/repark/**",
            "python/repark-parity/pyproject.toml",
            "python/repark-parity/src/**",
            "python/repark-parity/compat/**",
            "python/repark-parity/bench/**",
            "python/repark-parity/datasets/**",
            "python/repark-parity/fixtures/**",
            "python/repark-parity/tests/live_spark/*.json",
            "python/dbt-repark/**",
            "docs/examples/**",
            "docs/corpus/*.jsonl",
            "docs/guide/iceberg-guide.md",
            "docs/perf/profiles-1-probe/**",
            "docs/spark-sql-iceberg-parity.md",
            "task/roadmap/epic-term/v1-0-iceberg-v3-northstar.md",
            "scripts/check_example_coverage.py",
            "scripts/facade_shards.py",
            "scripts/check_lib_py.py",
            "scripts/check_python_conventions.py",
            "scripts/check_parity_live_dual_wire.py",
            "Makefile",
            "uv.lock",
            ".github/workflows/parity-live.yml",
            ".github/workflows/safety.yml",
            "docs/cutover/*.jsonl",
            "docs/engine/rows-baseline.tsv",
            "scripts/engine_rows.py",
            ".github/workflows/smoke.yml",
            ".github/workflows/cache-warm.yml",
        ),
        ENGINE_ONLY,
    ),
    Job(
        "engine",
        (
            *ENGINE_CRATES,
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
            ".cargo/config.toml",
            "clippy.toml",
            "rustfmt.toml",
            ".config/nextest.toml",
            "Makefile",
            "scripts/check_crate_dag.py",
            ".github/workflows/ci.yml",
            ".github/workflows/cache-warm.yml",
        ),
    ),
)

INERT: tuple[str, ...] = (
    "**/*.md",
    "task/**",
    "docs/**",
    "briefs/**",
    "scripts/**",
    "python/repark-parity/tests/**",
    "python/repark-parity/record_ta_goldens.py",
    ".github/**",
    ".typos.toml",
    ".taplo.toml",
    "deny.toml",
    ".pre-commit-config.yaml",
    "repo-manifest.toml",
    "CODEOWNERS",
)


@cache
def _glob_regex(pattern: str) -> re.Pattern[str]:
    parts: list[str] = []
    index = 0
    while index < len(pattern):
        if pattern.startswith("**/", index):
            parts.append("(?:.*/)?")
            index += 3
        elif pattern.startswith("**", index):
            parts.append(".*")
            index += 2
        elif pattern[index] == "*":
            parts.append("[^/]*")
            index += 1
        elif pattern[index] == "?":
            parts.append("[^/]")
            index += 1
        else:
            parts.append(re.escape(pattern[index]))
            index += 1
    return re.compile("".join(parts))


def matches_any(path: str, patterns: Iterable[str]) -> bool:
    """Return True when the repository-relative path matches one of the globs."""
    return any(_glob_regex(pattern).fullmatch(path) for pattern in patterns)


def outputs_for_path(path: str) -> frozenset[str]:
    """Return the outputs one changed path turns on; an unclassified path turns on all."""
    every = frozenset(job.output for job in JOBS)
    if matches_any(path, EVERY_JOB):
        return every
    hit = frozenset(
        job.output
        for job in JOBS
        if matches_any(path, job.reads) and not matches_any(path, job.skips)
    )
    if hit or matches_any(path, INERT):
        return hit
    return every


def classify(paths: Sequence[str] | None) -> dict[str, bool]:
    """Map every output to whether the changed paths can affect it; None or empty fails closed."""
    if not paths:
        return {job.output: True for job in JOBS}
    on: set[str] = set()
    for path in paths:
        on |= outputs_for_path(path)
    return {job.output: job.output in on for job in JOBS}


def _git(arguments: Sequence[str]) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(["git", *arguments], capture_output=True, check=False)


def changed_paths(base: str, head: str) -> list[str] | None:
    """Return the paths changed between two commits, or None when the diff cannot be trusted."""
    if not base or not head or re.fullmatch(r"0+", base):
        return None
    for commit in (base, head):
        if _git(["cat-file", "-e", f"{commit}^{{commit}}"]).returncode != 0:
            return None
    result = _git(["diff", "--name-only", "--no-renames", "-z", base, head, "--"])
    if result.returncode != 0:
        return None
    text = result.stdout.decode("utf-8", errors="surrogateescape")
    return [path for path in text.split("\0") if path]


def _parse_arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="ci_path_filter")
    parser.add_argument("--base", default="")
    parser.add_argument("--head", default="HEAD")
    return parser.parse_args(argv)


def main(argv: Sequence[str]) -> int:
    """Print one `output=true|false` line per job for GITHUB_OUTPUT; explain on stderr."""
    arguments = _parse_arguments(argv)
    paths = changed_paths(arguments.base, arguments.head)
    if paths is None:
        print(f"no trusted diff from base {arguments.base!r}: every job runs", file=sys.stderr)
    else:
        for path in paths:
            outputs = ",".join(sorted(outputs_for_path(path))) or "none"
            print(f"{outputs}\t{path}", file=sys.stderr)
    for output, value in classify(paths).items():
        print(f"{output}={'true' if value else 'false'}")
    reads = [path for path in paths or () if "rust_reads" in outputs_for_path(path)]
    print(f"rust_reads_paths={json.dumps(reads)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
