#!/usr/bin/env python3
from __future__ import annotations

import argparse
import math
import re
import statistics
import sys
import xml.etree.ElementTree as ET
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
    problems.extend(_empty_shards(rows, shards))
    return rows, shards, problems


def _empty_shards(rows: Sequence[_Row], shards: Sequence[int]) -> list[str]:
    return [
        f"shard {shard} has no file, so its job would collect nothing"
        for shard in shards
        if not any(row.shard == shard for row in rows)
    ]


def _report(rows: Sequence[_Row], shard: int, report: Path) -> int:
    expected = {row.path for row in rows if row.shard == shard}
    durations: dict[str, float] = {}
    try:
        cases = list(ET.parse(report).iter("testcase"))
    except (OSError, ET.ParseError) as error:
        print(
            f"::error::Shard {shard} left no readable JUnit report ({error}); pytest did not finish"
        )
        return 1
    for case in cases:
        name = case.get("file", "")
        path = f"python/repark/{name}" if name.startswith("tests/") else name
        if path in expected:
            durations[path] = durations.get(path, 0.0) + float(case.attrib["time"])
    if durations.keys() != expected:
        print(f"::warning::Incomplete durations for shard {shard}, check pytest file attributes")
    for path, seconds in sorted(durations.items()):
        print(f"facade-time\t{path}\t{shard}\t{seconds:.3f}")
    return 0


def _timings(log: Path, expected: dict[str, int], any_shard: bool) -> dict[str, float]:
    costs: dict[str, float] = {}
    with log.open(encoding="utf-8") as lines:
        for line in lines:
            _, marker, data = line.partition("facade-time\t")
            if not marker:
                continue
            match = ROW.fullmatch(data.rstrip())
            if match is None:
                raise ValueError(f"invalid timing record in {log}: {data!r}")
            path, shard, seconds = match.groups()
            moved = not any_shard and expected.get(path, int(shard)) != int(shard)
            if path in costs or moved:
                raise ValueError(f"duplicate or stale timing for {path} in {log}")
            if path not in expected:
                continue
            costs[path] = float(seconds)
            if not math.isfinite(costs[path]):
                raise ValueError(f"invalid duration for {path} in {log}")
    return costs


def _rebalance(
    rows: Sequence[_Row], shards: Sequence[int], logs: Sequence[Path], any_shard: bool = False
) -> list[_Row]:
    expected = {row.path: row.shard for row in rows}
    recorded: dict[str, list[float]] = {}
    for log in logs:
        for path, seconds in _timings(log, expected, any_shard).items():
            recorded.setdefault(path, []).append(seconds)
    missing = expected.keys() - recorded.keys()
    if missing:
        raise ValueError(f"missing timings for {len(missing)} files, including {min(missing)}")
    costs = {path: statistics.median(values) for path, values in recorded.items()}
    loads = dict.fromkeys(shards, 0.0)
    counts = dict.fromkeys(shards, 0)
    assigned: dict[str, int] = {}
    for path in sorted(costs, key=lambda name: (-costs[name], name)):
        target = min(shards, key=lambda shard: (loads[shard], counts[shard], shard))
        assigned[path] = target
        loads[target] += max(costs[path], 0.001)
        counts[target] += 1
    return [_Row(path, assigned[path], costs[path]) for path in sorted(assigned)]


def _parse_arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="facade_shards")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check")
    files = commands.add_parser("files")
    files.add_argument("shard", type=int)
    report = commands.add_parser("report", help="print per-file times from a pytest JUnit report")
    report.add_argument("shard", type=int)
    report.add_argument("xml", type=Path)
    balance = commands.add_parser(
        "rebalance", help="update the shard table from the full logs of smoke runs"
    )
    balance.add_argument("logs", type=Path, nargs="+")
    balance.add_argument("--any-shard", action="store_true", help="accept logs of earlier layouts")
    return parser.parse_args(argv)


def _main(root: Path, argv: Sequence[str]) -> int:
    arguments = _parse_arguments(argv)
    rows, shards, problems = _findings(root)
    if arguments.command == "rebalance":
        empty = set(_empty_shards(rows, shards))
        problems = [problem for problem in problems if problem not in empty]
    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    if problems:
        print(f"facade-shards: {len(problems)} finding(s) in {TABLE}", file=sys.stderr)
        return 1
    if arguments.command in ("files", "report"):
        if arguments.shard not in shards:
            print(f"ERROR: shard {arguments.shard} is not in {WORKFLOW}", file=sys.stderr)
            return 1
        if arguments.command == "report":
            return _report(rows, arguments.shard, arguments.xml)
        selected = (row for row in rows if row.shard == arguments.shard)
        for row in sorted(selected, key=lambda row: (-row.seconds, row.path)):
            print(row.path)
        return 0
    if arguments.command == "rebalance":
        try:
            rows = _rebalance(rows, shards, arguments.logs, arguments.any_shard)
        except ValueError as error:
            print(f"ERROR: {error}", file=sys.stderr)
            return 1
        lines = [HEADER, *(f"{row.path}\t{row.shard}\t{row.seconds:.3f}" for row in rows)]
        (root / TABLE).write_text("\n".join(lines) + "\n", encoding="utf-8")
    loads = ", ".join(f"{shard}={load:.0f}s" for shard, load in _loads(rows, shards).items())
    print(f"facade-shards: {len(rows)} test files, each in one of {len(shards)} shards ({loads})")
    return 0


if __name__ == "__main__":
    sys.exit(_main(REPO_ROOT, sys.argv[1:]))
