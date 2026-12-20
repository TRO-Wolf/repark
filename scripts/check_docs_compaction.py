#!/usr/bin/env python3
"""Check that the working documents are tracked and fit their byte budgets."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

CEILINGS: dict[str, int] = {
    "STATUS.md": 25_000,
    "briefs/next-sequence.md": 6_000,
    "AGENTS.md": 10_000,
}


def tracked(repo: Path) -> set[str]:
    """Return the paths tracked by Git."""
    out = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-z"], capture_output=True, check=True, text=True
    ).stdout
    return set(out.split("\0")[:-1])


def findings(repo: Path, ceilings: dict[str, int]) -> list[str]:
    """Report missing and oversized documents without requiring process metadata."""
    paths = tracked(repo)
    found: list[str] = []
    for path, ceiling in ceilings.items():
        if path not in paths:
            found.append(f"{path}: not tracked")
            continue
        size = (repo / path).stat().st_size
        if size > ceiling:
            found.append(
                f"{path}: {size} B exceeds its ceiling of {ceiling} B — compact it, or raise "
                "CEILINGS in scripts/check_docs_compaction.py in this PR with the reason"
            )
    return found


def main() -> int:
    """Run the gate over the repository."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--repo", type=Path, default=Path(__file__).resolve().parent.parent, help=argparse.SUPPRESS
    )
    arguments = parser.parse_args()
    try:
        found = findings(arguments.repo.resolve(), CEILINGS)
    except (subprocess.CalledProcessError, OSError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    if found:
        for line in found:
            print(line, file=sys.stderr)
        print(f"docs-compaction: FAIL — {len(found)} finding(s)", file=sys.stderr)
        return 1
    sizes = ", ".join(f"{p} {(arguments.repo / p).stat().st_size} B" for p in CEILINGS)
    print(f"docs-compaction: clean ({sizes})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
