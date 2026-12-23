#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path

VERSION = "repark-v7"
PREVIOUS = "repark-v6"
MANIFEST = Path("target/.repark-sources")
TRUSTED_REFS = frozenset({"refs/heads/main", "refs/heads/staging"})
TRUSTED_EVENTS = frozenset({"push", "schedule", "workflow_dispatch"})
ENVIRONMENT_PREFIXES = ("CARGO", "RUST", "CC", "CFLAGS", "CXX", "CMAKE")
VOLATILE = frozenset({"CARGO_HOME", "CARGO_TERM_COLOR", "RUSTUP_HOME"})
GRAPH_FILES = ("Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml")
WHEEL_FILES = ("python/repark/pyproject.toml",)


def may_save(writer: str, ref: str, event: str) -> bool:
    """Return whether a run may write the cache: a writer job on a trusted ref and event."""
    return writer == "true" and ref in TRUSTED_REFS and event in TRUSTED_EVENTS


def graph_hash(root: Path, family: str, environment: Mapping[str, str], rustc: str) -> str:
    """Hash what decides which units a build compiles: manifests, lockfile, toolchain, env."""
    listed = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True
    ).stdout
    files = sorted(
        name
        for name in (entry.decode() for entry in listed.split(b"\0") if entry)
        if name in GRAPH_FILES or name.rsplit("/", 1)[-1] == "Cargo.toml"
    )
    if family == "wheel":
        files += list(WHEEL_FILES)
    digest = hashlib.sha256()
    digest.update(f"{family}\0{rustc}\0".encode())
    for name in files:
        digest.update(f"{name}\0".encode())
        digest.update((root / name).read_bytes())
        digest.update(b"\0")
    for name in sorted(environment):
        if name.startswith(ENVIRONMENT_PREFIXES) and name not in VOLATILE and environment[name]:
            digest.update(f"{name}={environment[name]}\0".encode())
    return digest.hexdigest()[:20]


def keys(family: str, runner: str, graph: str, sha: str, trusted: bool) -> tuple[str, list[str]]:
    """Return the save key and the restore prefixes, nearest first."""
    family_prefix = f"{VERSION}-{family}-{runner}-"
    graph_prefix = f"{family_prefix}{graph}-"
    previous = f"{PREVIOUS}-{family}-{runner}-"
    if trusted:
        return f"{graph_prefix}{sha}", [graph_prefix, previous]
    return f"{graph_prefix}{sha}", [graph_prefix, family_prefix, previous]


def _tracked(root: Path) -> dict[bytes, bytes]:
    listed = subprocess.run(
        ["git", "ls-files", "-s", "-z"], cwd=root, capture_output=True, check=True
    ).stdout
    entries: dict[bytes, bytes] = {}
    for entry in listed.split(b"\0"):
        if entry:
            meta, path = entry.split(b"\t", 1)
            if not meta.startswith(b"160000"):
                entries[path] = meta
    return entries


def _recorded(manifest: Path) -> dict[bytes, tuple[bytes, int]]:
    if not manifest.is_file():
        return {}
    recorded: dict[bytes, tuple[bytes, int]] = {}
    for line in manifest.read_bytes().split(b"\0"):
        if line:
            meta, stamp, path = line.split(b"\t", 2)
            recorded[path] = (meta, int(stamp))
    return recorded


def stamp(root: Path, manifest: Path) -> tuple[int, int]:
    """Give unchanged files their recorded time and the rest the current time; count both."""
    now = time.time_ns()
    recorded = _recorded(root / manifest)
    same = 0
    changed = 0
    for path, meta in _tracked(root).items():
        entry = recorded.get(path)
        if entry is not None and entry[0] == meta:
            os.utime(root / path.decode(), ns=(entry[1], entry[1]), follow_symlinks=False)
            same += 1
        else:
            os.utime(root / path.decode(), ns=(now, now), follow_symlinks=False)
            changed += 1
    return same, changed


def record(root: Path, manifest: Path) -> int | None:
    """Write the blob, time and path of every tracked file; refuse when the tree is modified."""
    status = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        cwd=root,
        capture_output=True,
        check=True,
    ).stdout
    if status.strip():
        return None
    lines = [
        meta + b"\t" + str(os.lstat(root / path.decode()).st_mtime_ns).encode() + b"\t" + path
        for path, meta in sorted(_tracked(root).items())
    ]
    target = root / manifest
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(b"\0".join(lines) + b"\0")
    return len(lines)


def _cargo_home() -> Path:
    return Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo")


def _paths() -> str:
    home = _cargo_home()
    workspace = os.environ.get("GITHUB_WORKSPACE") or str(Path.cwd())
    return f"{home}/registry\n{home}/git\n{workspace}/target"


def _multiline(name: str, value: str) -> str:
    return f"{name}<<REPARK_CACHE_END\n{value}\nREPARK_CACHE_END\n"


def _key(root: Path) -> int:
    environment = os.environ
    family = environment["FAMILY"]
    trusted = may_save(
        environment.get("WRITER", "false"),
        environment.get("GITHUB_REF", ""),
        environment.get("GITHUB_EVENT_NAME", ""),
    )
    rustc = subprocess.run(
        ["rustc", "-vV"], cwd=root, capture_output=True, check=True, text=True
    ).stdout
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, check=True, text=True
    ).stdout.strip()
    graph = graph_hash(root, family, environment, rustc)
    runner = (
        f"{environment.get('RUNNER_OS', 'Linux')}-{environment.get('RUNNER_ARCH', 'X64').lower()}"
    )
    save_key, prefixes = keys(family, runner, graph, head, trusted)
    sys.stdout.write(f"key={save_key}\n")
    sys.stdout.write(f"graph={VERSION}-{family}-{runner}-{graph}-\n")
    sys.stdout.write(f"save={'true' if trusted else 'false'}\n")
    sys.stdout.write(_multiline("restore-keys", "\n".join(prefixes)))
    sys.stdout.write(_multiline("paths", _paths()))
    return 0


def _stamp(root: Path) -> int:
    matched = os.environ.get("MATCHED", "")
    graph = os.environ.get("GRAPH", "")
    same, changed = stamp(root, MANIFEST)
    print(
        f"rust-cache: restored {matched or 'nothing'}; {same} files as that build compiled them, "
        f"{changed} changed or new",
        file=sys.stderr,
    )
    hit = bool(graph) and matched.startswith(graph)
    sys.stdout.write(f"cache-hit={'true' if hit else 'false'}\n")
    return 0


def _record(root: Path) -> int:
    count = record(root, MANIFEST)
    if count is None:
        print("::warning::Tracked files changed during the job; the build is not saved.")
        sys.stdout.write("save=false\n")
        return 0
    for extracted in (_cargo_home() / "registry" / "src", _cargo_home() / "git" / "checkouts"):
        shutil.rmtree(extracted, ignore_errors=True)
    print(f"rust-cache: recorded {count} source files", file=sys.stderr)
    sys.stdout.write("save=true\n")
    sys.stdout.write(_multiline("paths", _paths()))
    return 0


def main() -> int:
    """Run one step of the Rust build cache: key, stamp or record."""
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=("key", "stamp", "record"))
    step = parser.parse_args().step
    root = Path.cwd()
    if step == "key":
        return _key(root)
    if step == "stamp":
        return _stamp(root)
    return _record(root)


if __name__ == "__main__":
    sys.exit(main())
