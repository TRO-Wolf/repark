from __future__ import annotations

import importlib
import os
import re
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[3]
_ACTION = _ROOT / ".github/actions/rust-cache/action.yml"
_SCRIPTS = _ROOT / "scripts"
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))
metrics = importlib.import_module("ci_build_metrics")


def _job(workflow: str, name: str) -> str:
    text = (_ROOT / f".github/workflows/{workflow}.yml").read_text(encoding="utf-8")
    return re.split(r"(?m)^  [\w-]+:$", text.split(f"\n  {name}:\n", 1)[1], maxsplit=1)[0]


def test_cache_policy_requires_a_trusted_event_and_ref() -> None:
    action = _ACTION.read_text(encoding="utf-8")
    assert 'default: "false"' in action.split("  writer:", 1)[1]
    assert " ".join(action.split("save-if: >-", 1)[1].split("}}", 1)[0].split()) == (
        "${{ inputs.writer == 'true' && "
        "(github.ref == 'refs/heads/main' || github.ref == 'refs/heads/staging') && "
        "(github.event_name == 'push' || github.event_name == 'schedule' || "
        "github.event_name == 'workflow_dispatch')"
    )
    for setting in (
        "shared-key: ${{ inputs.family }}",
        "add-rust-environment-hash-key: true",
        "cache-workspace-crates: false",
        "cache-bin: false",
        "hashFiles('Cargo.toml')",
        "hashFiles('python/repark/pyproject.toml')",
        "env-vars: REPARK_WORKSPACE REPARK_WHEEL",
    ):
        assert setting in action
    assert "github.sha" not in action


@pytest.mark.parametrize(
    ("workflow", "name", "warmer", "family"),
    [
        ("smoke", "build", "warm-wheel", "wheel"),
        ("ci", "rust-lint", "warm-lint", "lint"),
        ("ci", "rust-test", "warm-test", "test"),
        ("ci", "rust-test-cluster", "warm-cluster", "test-cluster"),
        ("ci", "engine", "warm-engine", "engine"),
        ("ci", "engine-bridge", "warm-engine-bridge", "engine-bridge"),
    ],
)
def test_warmers_match_consumers_and_only_warmers_skip_on_hits(
    workflow: str, name: str, warmer: str, family: str
) -> None:
    build = _job(workflow, name)
    warm = _job("cache-warm", warmer)
    for block in (build, warm):
        assert "uses: ./.github/actions/rust-cache" in block
        assert f'family: {family}\n          writer: "true"' in block
        if family == "wheel":
            assert "args: --out dist --profile ci --locked --compression-level 3" in block
    settings = (
        r"(?m)^ +(?:runs-on|CARGO_\w+|toolchain|components|python-version|maturin-version): .+"
    )
    assert re.findall(settings, warm) == re.findall(settings, build)
    assert "run: python3 scripts/ci_build_metrics.py" in build
    skip = "if: steps.dependencies.outputs.cache-hit != 'true'"
    assert skip not in build
    steps = warm.split('writer: "true"', 1)[1].split("\n      - ")[1:]
    assert steps and all(skip in step for step in steps)


def test_no_duplicate_push_warmer_or_writes_from_wheel_readers() -> None:
    text = (_ROOT / ".github/workflows/cache-warm.yml").read_text(encoding="utf-8")
    assert "  push:" not in text
    assert "  schedule:" in text and "  workflow_dispatch:" in text
    for reader in (_job("parity-live", "build"), _job("resource-bound-scale", "scale")):
        assert "uses: ./.github/actions/rust-cache" in reader
        assert "family: wheel" in reader and "writer:" not in reader


def _unit(root: Path, name: str, start: int, end: int | None) -> None:
    unit = root / "debug/.fingerprint" / name
    unit.mkdir(parents=True)
    marker = unit / "invoked.timestamp"
    marker.touch()
    os.utime(marker, (start, start))
    if end is not None:
        result = unit / "lib-crate.json"
        result.touch()
        os.utime(result, (end, end))


def test_measurement_excludes_restored_units_overlap_gaps_and_unfinished_work(
    tmp_path: Path,
) -> None:
    _unit(tmp_path, "old-aaa", 1, 4)
    _unit(tmp_path, "repark-core-bbb", 10, 20)
    _unit(tmp_path, "serde-ccc", 12, 14)
    _unit(tmp_path, "serde-ddd", 18, 22)
    _unit(tmp_path, "other-eee", 30, 32)
    _unit(tmp_path, "unfinished-fff", 31, None)
    assert metrics.measure_build(tmp_path, 5_000_000_000) == (
        14.0,
        {"repark-core", "serde", "other"},
    )


@pytest.mark.parametrize(
    ("hit", "count", "warn"),
    [("true", 10, True), ("false", 10, False), ("true", 9, False), ("true", 0, True)],
)
def test_rebuild_warning(
    tmp_path: Path, monkeypatch, capsys, hit: str, count: int, warn: bool
) -> None:
    marker = tmp_path / "repark-cache-restored"
    marker.touch()
    os.utime(marker, (1, 1))
    summary = tmp_path / "summary"
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setenv("CARGO_TARGET_DIR", str(tmp_path))
    monkeypatch.setenv("CACHE_HIT", hit)
    monkeypatch.chdir(_ROOT)
    for number in range(count):
        _unit(tmp_path, f"dep-{number}-abc", 3, 4)
    if count:
        _unit(tmp_path, "repark-core-abc", 3, 4)
    metrics.main()
    assert ("::warning::" in capsys.readouterr().out) is warn
    assert f"| {count} |" in summary.read_text(encoding="utf-8")
