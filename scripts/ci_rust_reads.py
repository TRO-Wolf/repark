#!/usr/bin/env python3
from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import NamedTuple

import check_ci_path_filter
import check_crate_dag
import crate_metadata

REPO_ROOT = Path(__file__).resolve().parent.parent
SPACE = re.compile(r"(?<!\\) ")


class Unit(NamedTuple):
    """One workspace compilation unit of the test build and the repository files it compiles."""

    package: str
    binary_id: str | None
    sources: frozenset[str]


def _relative(path: str, root: Path) -> str | None:
    try:
        return Path(path).resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return None


def dep_info(path: Path, root: Path) -> frozenset[str]:
    """Return the repository files a rustc dep-info file lists for its unit."""
    first = path.read_text(encoding="utf-8").split("\n", 1)[0]
    _, _, listed = first.partition(": ")
    found = (_relative(item.replace("\\ ", " "), root) for item in SPACE.split(listed.strip()))
    return frozenset(item for item in found if item)


def _binary_id(package: str, kinds: Sequence[str], name: str) -> str:
    if "test" in kinds:
        return f"{package}::{name}"
    for kind in ("bin", "example", "bench"):
        if kind in kinds:
            return f"{package}::{kind}/{name}"
    return package


def _package(manifest: str, names: dict[str, str]) -> str:
    if manifest not in names:
        with Path(manifest).open("rb") as handle:
            names[manifest] = tomllib.load(handle).get("package", {}).get("name", "")
    return names[manifest]


def units(messages: Iterable[Mapping], workspace: set[str], root: Path) -> list[Unit]:
    """Return the test binaries and plain libraries of workspace packages a build produced."""
    names: dict[str, str] = {}
    found: list[Unit] = []
    for message in messages:
        if message.get("reason") != "compiler-artifact":
            continue
        package = _package(message["manifest_path"], names)
        if package not in workspace:
            continue
        target = message["target"]
        kinds = target["kind"]
        executable = message.get("executable")
        if message["profile"]["test"] and executable:
            info = Path(f"{executable}.d")
            binary = _binary_id(package, kinds, target["name"])
        elif not message["profile"]["test"] and "custom-build" not in kinds:
            built = [Path(name) for name in message["filenames"]]
            library = next((name for name in built if name.suffix in (".rlib", ".so")), None)
            if library is None:
                continue
            info = library.with_name(f"{library.stem.removeprefix('lib')}.d")
            binary = None
        else:
            continue
        if info.is_file():
            found.append(Unit(package, binary, dep_info(info, root)))
    return found


def _closure(graph: Mapping[str, set[str]], start: str) -> set[str]:
    seen = {start}
    stack = [start]
    while stack:
        for dependency in graph.get(stack.pop(), set()):
            if dependency not in seen:
                seen.add(dependency)
                stack.append(dependency)
    return seen


def select(
    changed: Iterable[str], root: Path, built: Sequence[Unit], graph: Mapping[str, set[str]]
) -> list[str] | None:
    """Return the test binaries that read a changed path, or None when every binary must run."""
    files = check_ci_path_filter._tracked_files(root)
    reads, opaque = check_ci_path_filter.rust_reads(root, files)
    if opaque:
        return None
    changed = set(changed)
    engine = {f"crates/{name}/" for name in check_crate_dag.engine_packages()}
    wanted = {
        read.source
        for read in reads
        if not read.mention
        and not any(read.source.startswith(prefix) for prefix in engine)
        and changed & set(check_ci_path_filter._required_paths(read, files))
    }
    wanted |= {path for path in changed if any(path in unit.sources for unit in built)}
    tests = [unit for unit in built if unit.binary_id is not None]
    selected: set[str] = set()
    for source in sorted(wanted):
        owners = {
            unit.package for unit in built if unit.binary_id is None and source in unit.sources
        }
        hits = {unit.binary_id for unit in tests if source in unit.sources}
        if not owners and not hits:
            return None
        for owner in owners:
            hits |= {unit.binary_id for unit in tests if owner in _closure(graph, unit.package)}
        selected |= {hit for hit in hits if hit is not None}
    return sorted(selected)


def filterset(binaries: Sequence[str]) -> str:
    """Return the nextest filterset that selects exactly the given test binaries."""
    return " | ".join(f"binary_id(={binary})" for binary in binaries)


def _graph(root: Path) -> dict[str, set[str]]:
    packages = crate_metadata._metadata(root)["packages"]
    return {
        package["name"]: {dependency["name"] for dependency in package["dependencies"]}
        for package in packages
    }


def main(argv: Sequence[str]) -> int:
    """Build the workspace tests and run the binaries that read the changed paths given."""
    if argv[:1] == ["--json"]:
        argv = [str(path) for path in json.loads(argv[1] if len(argv) > 1 else "[]")]
    excludes = list(check_crate_dag.engine_exclude_arguments())
    build = subprocess.run(
        [
            *("cargo", "test", "--no-run", "--locked", "--workspace", *excludes),
            *("--message-format", "json-render-diagnostics"),
        ],
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    if build.returncode != 0:
        return build.returncode
    messages = [json.loads(line) for line in build.stdout.splitlines() if line.startswith("{")]
    graph = _graph(REPO_ROOT)
    binaries = select(argv, REPO_ROOT, units(messages, set(graph), REPO_ROOT), graph)
    run = ["cargo", "nextest", "run", "--locked", "--workspace", *excludes]
    if binaries is None:
        print("rust-reads: a changed path has a reader no unit lists; every binary runs")
    elif not binaries:
        print(f"rust-reads: no test binary reads {', '.join(argv)}")
        return 0
    else:
        print(f"rust-reads: {', '.join(argv)} -> {', '.join(binaries)}")
        run += ["-E", filterset(binaries)]
    return subprocess.run(run, cwd=REPO_ROOT, check=False).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
