#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import os
import stat
import subprocess
import sys
from pathlib import Path

VENDOR = "vendor/iceberg-rust"
MANIFEST = "MANIFEST.sha256"
OWN_FILES = frozenset({MANIFEST, "PROVENANCE.md"})


def _present_files(repo: Path) -> list[str]:
    listing = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", VENDOR],
        cwd=repo,
        capture_output=True,
        check=True,
    ).stdout.decode("utf-8")
    names = {path.removeprefix(f"{VENDOR}/") for path in listing.split("\0") if path}
    return sorted(name for name in names - OWN_FILES if os.path.lexists(repo / VENDOR / name))


def _row(root: Path, name: str) -> tuple[str, int]:
    path = root / name
    mode = path.lstat().st_mode
    if stat.S_ISLNK(mode):
        content = os.fsencode(path.readlink())
        return f"{hashlib.sha256(content).hexdigest()} 120000 {name}", 0
    content = path.read_bytes()
    kind = "100755" if mode & stat.S_IXUSR else "100644"
    return f"{hashlib.sha256(content).hexdigest()} {kind} {name}", content.count(b"\n")


def _by_name(rows: list[str]) -> dict[str, str]:
    return {row.split(" ", 2)[2]: row for row in rows}


def _problems(recorded: dict[str, str], present: dict[str, str]) -> list[str]:
    missing = [f"{name}: in the manifest, not in the tree" for name in recorded.keys() - present]
    extra = [f"{name}: in the tree, not in the manifest" for name in present.keys() - recorded]
    changed = [
        f"{name}: content or mode differs from the manifest"
        for name in recorded.keys() & present.keys()
        if recorded[name] != present[name]
    ]
    return sorted([*missing, *extra, *changed])


def _run(repo: Path, write: bool) -> int:
    root = repo / VENDOR
    measured = [_row(root, name) for name in _present_files(repo)]
    rows = [row for row, _ in measured]
    lines = sum(count for _, count in measured)
    if write:
        (root / MANIFEST).write_text("".join(f"{row}\n" for row in rows), encoding="utf-8")
        print(f"iceberg-vendor: wrote {len(rows)} files, {lines} lines")
        return 0
    recorded = (root / MANIFEST).read_text(encoding="utf-8").splitlines()
    problems = _problems(_by_name(recorded), _by_name(rows))
    if not recorded or len(recorded) != len(_by_name(recorded)):
        problems.append(f"{MANIFEST}: empty or lists a file twice")
    if problems:
        for problem in problems:
            print(f"ERROR: {VENDOR}/{problem}", file=sys.stderr)
        print(f"iceberg-vendor: FAIL, {len(problems)} finding(s)", file=sys.stderr)
        return 1
    print(f"iceberg-vendor: {len(rows)} files, {lines} lines match {VENDOR}/{MANIFEST}")
    return 0


def _main() -> int:
    parser = argparse.ArgumentParser(prog="check_iceberg_vendor.py")
    parser.add_argument("--write", action="store_true", help="record the tree as it is now")
    parser.add_argument(
        "--repo", type=Path, default=Path(__file__).resolve().parent.parent, help=argparse.SUPPRESS
    )
    arguments = parser.parse_args()
    try:
        return _run(arguments.repo.resolve(), arguments.write)
    except (OSError, IndexError, UnicodeDecodeError, subprocess.CalledProcessError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(_main())
