#!/usr/bin/env python3
from __future__ import annotations

import concurrent.futures
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

import check_crate_dag

REPO_ROOT = Path(__file__).resolve().parent.parent


def binaries(listing: Mapping) -> list[str]:
    """Return the path of every test binary a `cargo nextest list` JSON document names."""
    return sorted({suite["binary-path"] for suite in listing["rust-suites"].values()})


def counts(listing: Mapping) -> tuple[int, int]:
    """Return how many tests a `cargo nextest list` JSON document runs and how many it ignores."""
    cases = [
        case for suite in listing["rust-suites"].values() for case in suite["testcases"].values()
    ]
    ignored = sum(1 for case in cases if case.get("ignored"))
    return len(cases) - ignored, ignored


def _strip(path: str) -> tuple[str, int, int, int]:
    before = Path(path).stat().st_size
    code = subprocess.run(["strip", "--strip-all", path], check=False).returncode
    return path, code, before, Path(path).stat().st_size


def main() -> int:
    """Build the workspace test binaries and strip their symbol tables in place."""
    listing = subprocess.run(
        [
            *("cargo", "nextest", "list", "--locked", "--workspace"),
            *(*check_crate_dag.engine_exclude_arguments(), "--message-format", "json"),
        ],
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    if listing.returncode != 0:
        return listing.returncode
    document = json.loads(listing.stdout)
    paths = binaries(document)
    tests, ignored = counts(document)
    print(f"listed {tests} tests to run and {ignored} ignored in {len(paths)} test binaries")
    with concurrent.futures.ThreadPoolExecutor(os.cpu_count() or 1) as pool:
        results = list(pool.map(_strip, paths))
    failed = [path for path, code, _, _ in results if code != 0]
    for path in failed:
        print(f"ERROR: strip failed on {path}", file=sys.stderr)
    before = sum(result[2] for result in results)
    after = sum(result[3] for result in results)
    print(f"stripped {len(paths)} test binaries: {before} bytes before, {after} after")
    return 1 if failed or not paths else 0


if __name__ == "__main__":
    sys.exit(main())
