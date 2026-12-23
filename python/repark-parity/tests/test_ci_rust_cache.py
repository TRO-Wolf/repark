from __future__ import annotations

import importlib
import itertools
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[3]
_SCRIPTS = _ROOT / "scripts"
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))
cache = importlib.import_module("ci_rust_cache")

_RESTORE = _ROOT / ".github/actions/rust-cache/action.yml"
_SAVE = _ROOT / ".github/actions/rust-cache/save/action.yml"
_OLD = 1_000_000_000_000_000_000
_SECOND = 1_000_000_000


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)


def _names(root: Path) -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True
    ).stdout
    return [entry.decode() for entry in listed.split(b"\0") if entry]


def _touch_all(root: Path, stamp: int) -> None:
    for name in _names(root):
        os.utime(root / name, ns=(stamp, stamp))


def _entries(root: Path, manifest: Path) -> dict[str, int]:
    lines = [line for line in (root / manifest).read_bytes().split(b"\0") if line]
    return {line.split(b"\t", 2)[2].decode(): int(line.split(b"\t")[1]) for line in lines}


def _repository(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    (root / "crates/low/src").mkdir(parents=True)
    (root / "crates/high/src").mkdir(parents=True)
    (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\n', encoding="utf-8")
    (root / "Cargo.lock").write_text("version = 4\n", encoding="utf-8")
    (root / "crates/low/Cargo.toml").write_text('[package]\nname = "low"\n', encoding="utf-8")
    (root / "crates/high/Cargo.toml").write_text('[package]\nname = "high"\n', encoding="utf-8")
    (root / "crates/low/src/lib.rs").write_text("pub fn low() {}\n", encoding="utf-8")
    (root / "crates/high/src/lib.rs").write_text("pub fn high() {}\n", encoding="utf-8")
    _git(root, "init", "-q")
    _git(root, "add", "-A")
    _git(root, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "one")
    return root


def _mtime(root: Path, name: str) -> int:
    return (root / name).lstat().st_mtime_ns


def test_only_a_writer_on_a_trusted_ref_and_event_may_save() -> None:
    writers = ("true", "false", "")
    refs = ("refs/heads/main", "refs/heads/staging", "refs/pull/7/merge", "refs/heads/feature")
    events = ("push", "schedule", "workflow_dispatch", "pull_request", "pull_request_target")
    for writer, ref, event in itertools.product(writers, refs, events):
        expected = (
            writer == "true"
            and ref in ("refs/heads/main", "refs/heads/staging")
            and event in ("push", "schedule", "workflow_dispatch")
        )
        assert cache.may_save(writer, ref, event) is expected, (writer, ref, event)


def test_a_trusted_build_restores_only_its_own_graph_and_a_pull_request_falls_back() -> None:
    key, trusted = cache.keys("test", "Linux-x64", "g1", "abc", trusted=True)
    assert key == "repark-v7-test-Linux-x64-g1-abc"
    assert trusted == ["repark-v7-test-Linux-x64-g1-", "repark-v6-test-Linux-x64-"]
    key, reader = cache.keys("test", "Linux-x64", "g1", "abc", trusted=False)
    assert key == "repark-v7-test-Linux-x64-g1-abc"
    assert reader == [
        "repark-v7-test-Linux-x64-g1-",
        "repark-v7-test-Linux-x64-",
        "repark-v6-test-Linux-x64-",
    ]


def test_the_graph_hash_follows_manifests_lockfile_toolchain_and_environment(
    tmp_path: Path,
) -> None:
    root = _repository(tmp_path)
    base = cache.graph_hash(root, "test", {}, "rustc 1.96.0")
    assert cache.graph_hash(root, "lint", {}, "rustc 1.96.0") != base
    assert cache.graph_hash(root, "test", {}, "rustc 1.97.0") != base
    assert cache.graph_hash(root, "test", {"CARGO_INCREMENTAL": "0"}, "rustc 1.96.0") != base
    assert cache.graph_hash(root, "test", {"CARGO_HOME": "/x"}, "rustc 1.96.0") == base
    assert cache.graph_hash(root, "test", {"HOME": "/x"}, "rustc 1.96.0") == base
    (root / "crates/high/src/lib.rs").write_text("pub fn other() {}\n", encoding="utf-8")
    assert cache.graph_hash(root, "test", {}, "rustc 1.96.0") == base
    for name in ("Cargo.toml", "Cargo.lock", "crates/low/Cargo.toml"):
        before = (root / name).read_text(encoding="utf-8")
        (root / name).write_text(before + "\n", encoding="utf-8")
        assert cache.graph_hash(root, "test", {}, "rustc 1.96.0") != base, name
        (root / name).write_text(before, encoding="utf-8")
    assert cache.graph_hash(root, "test", {}, "rustc 1.96.0") == base


def test_a_restored_build_sees_unchanged_files_at_their_recorded_time(tmp_path: Path) -> None:
    root = _repository(tmp_path)
    manifest = Path("target/.repark-sources")
    assert cache.stamp(root, manifest) == (0, 6)
    assert cache.record(root, manifest) == 6
    recorded = _entries(root, manifest)["crates/low/src/lib.rs"]
    (root / "crates/high/src/lib.rs").write_text("pub fn changed() {}\n", encoding="utf-8")
    _git(root, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "two")
    for name in ("crates/low/src/lib.rs", "crates/high/src/lib.rs"):
        os.utime(root / name)
    assert cache.stamp(root, manifest) == (5, 1)
    assert _mtime(root, "crates/low/src/lib.rs") == recorded
    stamped = _mtime(root, "crates/high/src/lib.rs")
    assert cache.record(root, manifest) == 6
    entries = _entries(root, manifest)
    assert entries["crates/low/src/lib.rs"] == recorded
    assert entries["crates/high/src/lib.rs"] == stamped


@pytest.mark.parametrize(
    "offset",
    [60 * _SECOND, -5 * _SECOND],
    ids=["checked-out-after-the-recorded-time", "checked-out-before-the-recorded-time"],
)
def test_a_changed_or_new_file_is_never_older_than_the_stamp(tmp_path: Path, offset: int) -> None:
    root = _repository(tmp_path)
    manifest = Path("target/.repark-sources")
    _touch_all(root, _OLD)
    assert cache.record(root, manifest) == 6
    (root / "crates/high/src/lib.rs").write_text("pub fn changed() {}\n", encoding="utf-8")
    (root / "crates/high/src/new.rs").write_text("pub fn new() {}\n", encoding="utf-8")
    _git(root, "add", "crates/high/src/new.rs")
    _git(root, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "two")
    _touch_all(root, _OLD + offset)
    called = time.time_ns()
    assert cache.stamp(root, manifest) == (5, 2)
    changed = ("crates/high/src/lib.rs", "crates/high/src/new.rs")
    assert {name: _mtime(root, name) >= called for name in changed} == dict.fromkeys(changed, True)
    for name in ("Cargo.toml", "Cargo.lock", "crates/low/src/lib.rs", "crates/high/Cargo.toml"):
        assert _mtime(root, name) == _OLD, name
    stamped = {name: _mtime(root, name) for name in _names(root)}
    assert cache.record(root, manifest) == 7
    assert _entries(root, manifest) == stamped


def test_without_a_manifest_every_file_is_never_older_than_the_stamp(tmp_path: Path) -> None:
    root = _repository(tmp_path)
    _touch_all(root, _OLD)
    called = time.time_ns()
    assert cache.stamp(root, Path("target/.repark-sources")) == (0, 6)
    names = _names(root)
    assert {name: _mtime(root, name) >= called for name in names} == dict.fromkeys(names, True)


def test_a_tree_changed_during_the_job_is_never_recorded(tmp_path: Path) -> None:
    root = _repository(tmp_path)
    (root / "crates/low/src/lib.rs").write_text("pub fn edited() {}\n", encoding="utf-8")
    assert cache.record(root, Path("target/.repark-sources")) is None
    assert not (root / "target/.repark-sources").exists()


def test_the_actions_save_only_what_the_restore_step_allows() -> None:
    restore = _RESTORE.read_text(encoding="utf-8")
    save = _SAVE.read_text(encoding="utf-8")
    assert 'default: "false"' in restore.split("  writer:", 1)[1]
    assert "actions/cache/restore@" in restore
    assert "actions/cache/save@" not in restore
    assert "github.sha" not in restore + save
    assert "run: python3 scripts/ci_rust_cache.py key" in restore
    assert "run: python3 scripts/ci_rust_cache.py stamp" in restore
    steps = save.split("\n    - ")[1:]
    assert len(steps) == 2
    assert "if: inputs.save == 'true'\n" in steps[0]
    assert "run: python3 scripts/ci_rust_cache.py record" in steps[0]
    assert "if: inputs.save == 'true' && steps.record.outputs.save == 'true'" in steps[1]
    assert "actions/cache/save@" in steps[1]


def _jobs(text: str) -> dict[str, str]:
    body = text.split("\njobs:\n", 1)[1]
    names = re.findall(r"(?m)^  ([\w-]+):$", body)
    blocks = re.split(r"(?m)^  [\w-]+:$", body)[1:]
    return dict(zip(names, blocks, strict=True))


@pytest.mark.parametrize(
    "workflow",
    ["ci", "smoke", "cache-warm", "cluster-nightly", "parity-live", "resource-bound-scale"],
)
def test_every_writer_saves_last_and_no_reader_saves(workflow: str) -> None:
    text = (_ROOT / f".github/workflows/{workflow}.yml").read_text(encoding="utf-8")
    for name, block in _jobs(text).items():
        if "uses: ./.github/actions/rust-cache\n" not in block:
            assert "rust-cache/save" not in block, name
            continue
        steps = block.split("\n      - ")
        if 'writer: "true"' in block:
            assert "uses: ./.github/actions/rust-cache/save" in steps[-1], name
            assert "key: ${{ steps.dependencies.outputs.key }}" in steps[-1], name
            assert "save: ${{ steps.dependencies.outputs.save }}" in steps[-1], name
        else:
            assert "rust-cache/save" not in block, name
