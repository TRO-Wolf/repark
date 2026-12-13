#!/usr/bin/env python3
from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parent.parent
TESTS = "python/repark/tests"
TABLE = f"{TESTS}/facade_shards.tsv"
WORKFLOW = ".github/workflows/smoke.yml"
HEADER = "path\tshard\tseconds"
MATRIX = re.compile(r"(?m)^ +shard: \[([0-9, ]+)\] *$")
ROW = re.compile(r"([^\t]+)\t([0-9]+)\t([0-9]+(?:\.[0-9]+)?)")


class _Row(NamedTuple):
    path: str
    shard: int
    seconds: float


def _tree_files(root: Path) -> set[str]:
    return {
        path.relative_to(root).as_posix()
        for path in (root / TESTS).rglob("test_*.py")
        if path.is_file()
    }


def _matrix_shards(root: Path) -> list[int]:
    match = MATRIX.search((root / WORKFLOW).read_text(encoding="utf-8"))
    if match is None:
        return []
    return [int(value) for value in match.group(1).split(",")]


def _read_table(root: Path) -> tuple[list[_Row], list[str]]:
    lines = (root / TABLE).read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != HEADER:
        return [], [f"{TABLE}:1: the first line must be {HEADER!r}"]
    rows: list[_Row] = []
    problems: list[str] = []
    for number, line in enumerate(lines[1:], start=2):
        match = ROW.fullmatch(line)
        if match is None:
            problems.append(f"{TABLE}:{number}: expected path<TAB>shard<TAB>seconds, got {line!r}")
            continue
        rows.append(_Row(match.group(1), int(match.group(2)), float(match.group(3))))
    return rows, problems


def _loads(rows: Sequence[_Row], shards: Sequence[int]) -> dict[int, float]:
    loads = dict.fromkeys(shards, 0.0)
    for row in rows:
        if row.shard in loads:
            loads[row.shard] += row.seconds
    return loads


def _findings(root: Path) -> tuple[list[_Row], list[int], list[str]]:
    rows, problems = _read_table(root)
    shards = _matrix_shards(root)
    if not shards:
        problems.append(f"{WORKFLOW}: no `shard: [...]` matrix for the facade job")
    loads = _loads(rows, shards)
    lightest = min(loads, key=lambda shard: loads[shard]) if loads else 0
    seen = Counter(row.path for row in rows)
    for path, count in sorted(seen.items()):
        if count > 1:
            where = ", ".join(str(row.shard) for row in rows if row.path == path)
            problems.append(f"{path} is in {count} shards ({where}); a file runs in exactly one")
    tree = _tree_files(root)
    for path in sorted(tree - seen.keys()):
        problems.append(f"{path} is in no shard: add the row '{path}\\t{lightest}\\t0' to {TABLE}")
    for path in sorted(seen.keys() - tree):
        problems.append(f"{TABLE} names {path}, which is no test file in the tree")
    for row in rows:
        if row.shard not in loads:
            problems.append(f"{row.path} is in shard {row.shard}, which no facade job runs")
    for shard in shards:
        if not any(row.shard == shard for row in rows):
            problems.append(f"shard {shard} has no file, so its job would collect nothing")
    return rows, shards, problems


def _parse_arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="facade_shards")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check")
    files = commands.add_parser("files")
    files.add_argument("shard", type=int)
    return parser.parse_args(argv)


def _main(root: Path, argv: Sequence[str]) -> int:
    arguments = _parse_arguments(argv)
    rows, shards, problems = _findings(root)
    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    if problems:
        print(f"facade-shards: {len(problems)} finding(s) in {TABLE}", file=sys.stderr)
        return 1
    if arguments.command == "files":
        if arguments.shard not in shards:
            print(f"ERROR: shard {arguments.shard} is not in {WORKFLOW}", file=sys.stderr)
            return 1
        for path in sorted(row.path for row in rows if row.shard == arguments.shard):
            print(path)
        return 0
    loads = ", ".join(f"{shard}={load:.0f}s" for shard, load in _loads(rows, shards).items())
    print(f"facade-shards: {len(rows)} test files, each in one of {len(shards)} shards ({loads})")
    return 0


if __name__ == "__main__":
    sys.exit(_main(REPO_ROOT, sys.argv[1:]))
