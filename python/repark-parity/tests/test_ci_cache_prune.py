from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[3]
_WORKFLOWS = _REPO / ".github" / "workflows"
if str(_REPO / "scripts") not in sys.path:
    sys.path.insert(0, str(_REPO / "scripts"))
prune = importlib.import_module("ci_cache_prune")

_STAGING = "refs/heads/staging"
_MAIN = "refs/heads/main"


def _cache(number: int, key: str, ref: str = _STAGING) -> dict:
    return {
        "id": number,
        "key": key,
        "ref": ref,
        "created_at": f"2026-12-23T{number:02d}:00:00Z",
        "size_in_bytes": number * 10**8,
    }


_CACHES = [
    _cache(1, "repark-v7-test-Linux-x64-aaa-c1"),
    _cache(2, "repark-v7-test-Linux-x64-bbb-c2"),
    _cache(3, "repark-v7-test-Linux-x64-bbb-c3"),
    _cache(4, "repark-v7-engine-Linux-x64-eee-c3"),
    _cache(5, "repark-v7-engine-bridge-Linux-x64-fff-c2"),
    _cache(6, "repark-v7-engine-bridge-Linux-x64-fff-c3"),
    _cache(7, "repark-v6-test-Linux-x64-old"),
    _cache(8, "repark-v7-test-Linux-x64-bbb-m1", _MAIN),
    _cache(9, "setup-uv-2-x86_64-unknown-linux-gnu"),
    _cache(10, "repark-v6-lint-Linux-x64-old"),
]


def test_a_family_keeps_its_newest_builds_on_the_pushed_branch_only() -> None:
    doomed = prune.stale(_CACHES, ["test", "engine"], "Linux-x64", _STAGING, 1)
    assert sorted(cache["id"] for cache in doomed) == [1, 2, 7]
    doomed = prune.stale(_CACHES, ["test"], "Linux-x64", _STAGING, 2)
    assert sorted(cache["id"] for cache in doomed) == [1, 7]


def test_engine_and_engine_bridge_are_separate_families() -> None:
    assert [c["id"] for c in prune.stale(_CACHES, ["engine"], "Linux-x64", _STAGING, 1)] == []
    doomed = prune.stale(_CACHES, ["engine-bridge"], "Linux-x64", _STAGING, 1)
    assert [cache["id"] for cache in doomed] == [5]


def test_an_older_version_goes_only_once_the_current_version_has_a_build() -> None:
    assert prune.stale(_CACHES, ["lint"], "Linux-x64", _STAGING, 1) == []
    assert [c["id"] for c in prune.stale(_CACHES, ["test"], "Linux-x64", _MAIN, 1)] == []


class _Api:
    def __init__(self) -> None:
        self.deleted: list[str] = []
        self.pages = [_CACHES[:6], _CACHES[6:]]

    def __call__(self, method: str, url: str, token: str) -> bytes:
        assert token == "token"
        if method == "DELETE":
            self.deleted.append(url.rsplit("/", 1)[1])
            return b""
        page = int(url.rsplit("page=", 1)[1])
        return json.dumps({"actions_caches": self.pages[page - 1]}).encode()


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> _Api:
    fake = _Api()
    monkeypatch.setattr(prune, "PAGE", 6)
    monkeypatch.setattr(prune, "_request", fake)
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GH_TOKEN", "token")
    monkeypatch.setenv("RUNNER_OS", "Linux")
    monkeypatch.setenv("RUNNER_ARCH", "X64")
    return fake


def test_a_trusted_push_deletes_what_it_superseded(
    api: _Api, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("GITHUB_REF", _STAGING)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "push")
    assert prune.main(["--family", "test", "--family", "engine-bridge"]) == 0
    assert sorted(api.deleted, key=int) == ["1", "2", "5", "7"]
    assert "10 caches, 5.50 GB; after the prune 6 caches, 4.00 GB" in capsys.readouterr().out


def test_a_pull_request_never_deletes_and_a_dry_run_only_prints(
    api: _Api, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("GITHUB_REF", "refs/pull/7/merge")
    monkeypatch.setenv("GITHUB_EVENT_NAME", "pull_request")
    assert prune.main(["--family", "test"]) == 1
    monkeypatch.setenv("GITHUB_REF", _STAGING)
    assert prune.main(["--family", "test", "--dry-run"]) == 0
    assert api.deleted == []
    assert "would delete repark-v7-test-Linux-x64-aaa-c1" in capsys.readouterr().out
    monkeypatch.setenv("GITHUB_EVENT_NAME", "push")
    assert prune.main(["--family", "test", "--keep", "0"]) == 1
    assert api.deleted == []


@pytest.mark.parametrize(
    ("workflow", "families"),
    [
        ("ci.yml", "--family lint --family test --family engine --family engine-bridge"),
        ("smoke.yml", "--family wheel"),
    ],
)
def test_only_a_push_job_after_the_savers_holds_the_write_token(
    workflow: str, families: str
) -> None:
    text = (_WORKFLOWS / workflow).read_text(encoding="utf-8")
    block = text.split("\n  cache-prune:\n", 1)[1].split("\n\n  ", 1)[0]
    assert "    if: always() && github.event_name == 'push'\n" in block
    assert "      actions: write\n" in block
    assert f"run: python3 scripts/ci_cache_prune.py {families}" in block
    assert text.count("actions: write") == 1
    for gate in ("rust-lint-gate", "rust-test-gate", "smoke"):
        if f"\n  {gate}:\n" in text:
            needs = text.split(f"\n  {gate}:\n", 1)[1].split("\n    steps:", 1)[0]
            assert "cache-prune" not in needs
