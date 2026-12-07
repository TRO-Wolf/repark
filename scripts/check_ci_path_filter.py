#!/usr/bin/env python3
from __future__ import annotations

import posixpath
import re
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import NamedTuple

import check_crate_dag
import ci_path_filter
import crate_metadata

OLD_ROWS: tuple[str, ...] = ("rust", "python_wheel")

REPO_ROOT = Path(__file__).resolve().parent.parent

LITERAL = re.compile(r'r(#*)"(.*?)"\1|"((?:[^"\\\n]|\\.)*)"', re.DOTALL)
TOKEN = re.compile(r"[A-Za-z0-9_.\-/]+")
CLIMB = re.compile(
    r"CARGO_MANIFEST_DIR[\s\S]*?(\.parent\(\)|\"/?\.\./)" r"|include_(str|bytes)!\(\"\.\./"
)

NARROWED: Mapping[tuple[str, str], str] = {
    (
        "crates/repark-spark/tests/unit/v3_lineage.rs",
        "task/ledgers",
    ): "task/ledgers/**/*v3-4-serve-lineage-columns-ledger.md",
}


class RustRead(NamedTuple):
    """A path outside crates/ that a Rust source names, with the place that names it."""

    source: str
    line: int
    token: str
    target: str
    is_directory: bool


def _tracked_files(root: Path) -> list[str]:
    listing = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True
    ).stdout.decode("utf-8", errors="surrogateescape")
    return [path for path in listing.split("\0") if path]


def _directories(files: Iterable[str]) -> set[str]:
    found: set[str] = set()
    for path in files:
        parent = posixpath.dirname(path)
        while parent and parent not in found:
            found.add(parent)
            parent = posixpath.dirname(parent)
    return found


def _resolve(token: str, source: str, files: set[str], directories: set[str]) -> str | None:
    crate = "/".join(source.split("/")[:2])
    for base in ("", posixpath.dirname(source), crate, "crates"):
        target = posixpath.normpath(posixpath.join(base, token.lstrip("/")))
        if target.startswith("..") or target == ".":
            continue
        if target in files or target in directories:
            return target
    return None


def rust_reads(root: Path, files: Sequence[str]) -> tuple[list[RustRead], list[str]]:
    """Return every out-of-crate path a Rust file names, and the crate escapes naming none."""
    tracked = set(files)
    directories = _directories(files)
    reads: list[RustRead] = []
    opaque: list[str] = []
    for source in sorted(path for path in files if path.startswith("crates/")):
        if not source.endswith(".rs"):
            continue
        text = (root / source).read_text(encoding="utf-8")
        resolved_any = False
        for match in LITERAL.finditer(text):
            body = match.group(2) if match.group(2) is not None else match.group(3)
            line = text.count("\n", 0, match.start()) + 1
            for token in TOKEN.findall(body):
                if "/" not in token:
                    continue
                target = _resolve(token, source, tracked, directories)
                if target is None:
                    continue
                resolved_any = True
                if target == "crates" or target.startswith("crates/"):
                    continue
                reads.append(RustRead(source, line, token, target, target in directories))
        if CLIMB.search(text) and not resolved_any:
            opaque.append(source)
    return reads, opaque


def _required_paths(read: RustRead, files: Sequence[str]) -> list[str]:
    narrowed = NARROWED.get((read.source, read.target))
    if narrowed is not None:
        return [path for path in files if ci_path_filter.matches_any(path, (narrowed,))]
    if not read.is_directory:
        return [read.target]
    return [path for path in files if path.startswith(f"{read.target}/")]


def _job_for(source: str) -> str:
    engine = {f"crates/{name}" for name in check_crate_dag.engine_packages()}
    return "engine" if "/".join(source.split("/")[:2]) in engine else "rust"


def findings(root: Path) -> tuple[list[str], int]:
    """Return one finding per Rust-read path the classifier would let its crate's job skip."""
    files = _tracked_files(root)
    reads, opaque = rust_reads(root, files)
    problems = [
        f"{source}: climbs out of its crate but names no path this guard can resolve"
        for source in opaque
    ]
    covered: set[str] = set()
    for read in reads:
        required = _required_paths(read, files)
        if not required:
            problems.append(f"{read.source}:{read.line}: {read.token!r} narrows to no file")
        job = _job_for(read.source)
        for path in required:
            if job in ci_path_filter.outputs_for_path(path):
                covered.add(path)
                continue
            problems.append(
                f"{read.source}:{read.line}: names {read.token!r}; a change to {path} "
                f"would skip the {job} job (scripts/ci_path_filter.py JOBS)"
            )
    return problems, len(covered)


def _built_by_shipping_crates(metadata: dict) -> dict[str, str]:
    engine = set(check_crate_dag.engine_packages())
    edges: dict[str, set[str]] = {}
    for package in metadata.get("packages", []):
        targets = {dependency["name"] for dependency in package.get("dependencies", [])}
        edges[package["name"]] = targets
    reached: dict[str, str] = {}
    queue = [(name, name) for name in sorted(edges) if name not in engine]
    while queue:
        name, origin = queue.pop()
        for target in sorted(edges.get(name, set()) & engine):
            if target not in reached:
                reached[target] = origin
                queue.append((target, origin))
    return reached


def engine_boundary(root: Path, metadata: dict) -> list[str]:
    """Return a finding when an engine change could skip a job that builds the engine crate."""
    problems: list[str] = []
    built = _built_by_shipping_crates(metadata)
    for name in check_crate_dag.engine_packages():
        if not (root / "crates" / name / "Cargo.toml").is_file():
            problems.append(f"crates/{name}/Cargo.toml: no engine crate where the filter looks")
            continue
        outputs = ci_path_filter.outputs_for_path(f"crates/{name}/src/lib.rs")
        if "engine" not in outputs:
            problems.append(f"crates/{name}/: a change would skip the engine job")
        if name in built and not set(OLD_ROWS) <= outputs:
            problems.append(
                f"crates/{name}/: {built[name]} depends on {name}, so the old Rust and wheel jobs "
                f"build it; add {name} to BUILT_BY_SHIPPING_CRATES in scripts/ci_path_filter.py"
            )
    return problems


def main() -> int:
    """Fail when the classifier would skip the Rust jobs for a path a Rust test reads."""
    problems, covered = findings(REPO_ROOT)
    problems += engine_boundary(REPO_ROOT, crate_metadata._metadata(REPO_ROOT))
    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    if problems:
        print(f"ci-path-filter guard: {len(problems)} finding(s)", file=sys.stderr)
        return 1
    print(
        f"ci-path-filter guard: {covered} out-of-crate paths Rust names all run their crate's "
        f"job; {len(check_crate_dag.engine_packages())} engine crates run the engine job and no "
        f"shipping crate builds one the old jobs skip"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
