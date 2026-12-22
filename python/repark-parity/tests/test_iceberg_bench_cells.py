from __future__ import annotations

import importlib.util
import os
import sys
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

BENCH = Path(__file__).resolve().parents[1] / "bench"


def _load(name: str, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    path = BENCH / name
    monkeypatch.syspath_prepend(str(BENCH / "writepath"))
    spec = importlib.util.spec_from_file_location(path.stem, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, path.stem, module)
    spec.loader.exec_module(module)
    return module


def _row(seconds: float, files: int) -> dict[str, Any]:
    return {"seconds": seconds, "operation": "overwrite", "added-data-files": files}


def test_dml_summary_keeps_the_median_the_spread_and_the_last_files(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probe = _load("writepath/probe_dml.py", monkeypatch)
    rows = [
        {**{name: _row(value, 4) for name in probe.STATEMENTS}, "scan_after": {"seconds": value}}
        for value in (3.0, 1.0, 9.0)
    ]
    cells = probe.summarise(rows)
    assert cells["merge"] == {
        "median_s": 3.0,
        "min_s": 1.0,
        "spread_s": 8.0,
        "operation": "overwrite",
        "added-data-files": 4,
    }
    assert set(cells["scan_after"]) == {"median_s", "min_s", "spread_s"}


def test_dml_statements_cover_the_three_layouts(monkeypatch: pytest.MonkeyPatch) -> None:
    probe = _load("writepath/probe_dml.py", monkeypatch)
    assert list(probe.STATEMENTS) == ["create", "merge", "delete", "update"]
    assert probe.LAYOUTS == {
        "cow": ("2", "copy-on-write"),
        "mor": ("2", "merge-on-read"),
        "dv": ("3", "merge-on-read"),
    }
    text = probe.STATEMENTS["create"].format(t="hc.dml.t0", version="3", mode="merge-on-read")
    assert text.count("'merge-on-read'") == 3 and "'format-version'='3'" in text


def test_pin_refuses_more_processors_than_the_process_may_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probe = _load("writepath/probe_dml.py", monkeypatch)
    chosen: list[set[int]] = []
    monkeypatch.setattr(os, "sched_getaffinity", lambda _: {4, 9, 2})
    monkeypatch.setattr(os, "sched_setaffinity", lambda _, cpus: chosen.append(cpus))
    assert probe.pin(2) == 2
    assert chosen == [{2, 4}]
    with pytest.raises(SystemExit, match="only 3"):
        probe.pin(4)


class _Session:
    def __init__(self) -> None:
        self.read = self
        self.loads = 0
        self.queries: list[str] = []
        self.views: list[str] = []

    def format(self, name: str) -> _Session:
        assert name == "iceberg"
        return self

    def load(self, path: str) -> _Session:
        self.loads += 1
        return self

    def __getattr__(self, name: str) -> Callable[[str], None]:
        assert name == "createOrReplaceTempView"
        return self.views.append

    def sql(self, text: str) -> _Session:
        self.queries.append(text)
        return self

    def collect(self) -> list[tuple[int]]:
        return [(0,)]


def test_planning_cells_load_the_table_again_for_each_repeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cells = _load("icescan/plan_cells.py", monkeypatch)
    session = _Session()
    result = cells.time_cell(session, Path("bed"), cells.CELLS["prune_files"], 5)
    assert session.loads == len(session.queries) == 6
    assert session.views == ["bed"] * 6
    assert result["answer"] == 0
    assert set(result) == {"answer", "first_ms", "median_ms", "spread_ms"}
    assert set(cells.CELLS) == {"count_all", "prune_files", "prune_manifests"}
