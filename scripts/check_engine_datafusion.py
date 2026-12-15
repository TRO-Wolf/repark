#!/usr/bin/env python3
from __future__ import annotations

import re
import sys
import tomllib
from collections import deque
from pathlib import Path

import check_crate_dag
import crate_metadata
import engine_rust_scan

BRIDGE = check_crate_dag.BRIDGE
BANNED_PREFIX = "datafusion"
SCANNED_DIRECTORIES: tuple[str, ...] = ("src", "tests", "benches")
WORD = re.compile(BANNED_PREFIX, re.IGNORECASE)


def lock_graph(lock_text: str) -> dict[str, set[str]]:
    """Return package name -> the names it depends on, over every version in a Cargo.lock."""
    graph: dict[str, set[str]] = {}
    for package in tomllib.loads(lock_text).get("package", []):
        names = {entry.split(" ")[0] for entry in package.get("dependencies", [])}
        graph.setdefault(package["name"], set()).update(names)
    return graph


def _declared(metadata: dict, crate: str) -> set[str]:
    for package in metadata.get("packages", []):
        if package["name"] == crate:
            return {dependency["name"] for dependency in package.get("dependencies", [])}
    return set()


def _reach(start: set[str], graph: dict[str, set[str]]) -> dict[str, list[str]]:
    paths = {name: [name] for name in sorted(start)}
    queue = deque(sorted(start))
    while queue:
        name = queue.popleft()
        if name.startswith(BANNED_PREFIX):
            continue
        for target in sorted(graph.get(name, set())):
            if target not in paths:
                paths[target] = [*paths[name], target]
                queue.append(target)
    return paths


def dependency_findings(
    crate: str, metadata: dict, graph: dict[str, set[str]]
) -> list[engine_rust_scan.Finding]:
    """Return a finding for each `datafusion*` package the crate reaches, by any kind of edge."""
    start = _declared(metadata, crate) | graph.get(crate, set())
    reached = _reach(start, graph)
    return [
        engine_rust_scan.Finding(
            f"crates/{crate}/Cargo.toml",
            0,
            "dependency",
            f"{crate} reaches {name} through {' -> '.join([crate, *path])}",
        )
        for name, path in sorted(reached.items())
        if name.startswith(BANNED_PREFIX)
    ]


def source_findings(root: Path, crate: str, directory: Path) -> list[engine_rust_scan.Finding]:
    """Return a finding for each file under src/, tests/ or benches/ that names DataFusion."""
    found: list[engine_rust_scan.Finding] = []
    for part in SCANNED_DIRECTORIES:
        base = directory / part
        files = sorted(path for path in base.rglob("*") if path.is_file()) if base.is_dir() else []
        for path in files:
            text = path.read_text(encoding="utf-8", errors="replace")
            code = (
                engine_rust_scan.blank_literals_and_comments(text) if path.suffix == ".rs" else text
            )
            match = WORD.search(code)
            if match is not None:
                found.append(
                    engine_rust_scan.Finding(
                        engine_rust_scan.relative(root, path),
                        engine_rust_scan.line_of(text, match.start()),
                        "source",
                        f"{crate} names {match.group(0)!r} outside a string literal",
                    )
                )
    return found


def findings(
    root: Path, metadata: dict, graph: dict[str, set[str]]
) -> tuple[list[engine_rust_scan.Finding], int]:
    """Return every finding over the engine crates below the bridge, and how many were checked."""
    found: list[engine_rust_scan.Finding] = []
    checked = 0
    for crate, directory in engine_rust_scan.engine_crates(root).items():
        if crate == BRIDGE:
            continue
        checked += 1
        found.extend(dependency_findings(crate, metadata, graph))
        found.extend(source_findings(root, crate, directory))
    return found, checked


def main() -> int:
    """Fail when an engine crate other than the bridge reaches or names DataFusion (rule 6)."""
    root = engine_rust_scan.REPO_ROOT
    metadata = crate_metadata._metadata(root)
    graph = lock_graph((root / "Cargo.lock").read_text(encoding="utf-8"))
    found, checked = findings(root, metadata, graph)
    for finding in found:
        print(f"ERROR: {finding.path}:{finding.line}: {finding.detail}", file=sys.stderr)
    if found:
        print(
            f"engine-datafusion: FAIL — {len(found)} finding(s); only {BRIDGE} may name "
            f"DataFusion (rule 6, scripts/map.md)",
            file=sys.stderr,
        )
        return 1
    if checked == 0:
        print("ERROR: engine-datafusion checked no engine crate", file=sys.stderr)
        return 1
    print(
        f"engine-datafusion: {checked} engine crates below the bridge reach no datafusion* "
        f"package and name none in src/, tests/ or benches/"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
