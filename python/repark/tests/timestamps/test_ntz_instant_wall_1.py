from __future__ import annotations

import json
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _record_ntz_instant_wall_1 as recorder
import pytest

from repark import ReparkSession
from repark.spark import functions

_CELLS: dict[str, Any] = json.loads(recorder.ORACLE_PATH.read_text(encoding="utf-8"))["cells"]


@pytest.fixture(autouse=True)
def _utc_process_zone(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("TZ", "UTC")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def _open(cell: dict[str, Any], warehouse: Path) -> ReparkSession:
    builder = (
        ReparkSession.builder.appName("ntz-instant-wall-1")
        .config("spark.sql.session.timeZone", cell["zone"])
        .config("spark.sql.ansi.enabled", cell["ansi"])
    )
    if cell["session"] == "blt":
        builder = builder.config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    session = builder.getOrCreate()
    session.register_memory_catalog("sc", str(warehouse))
    return session


def test_the_oracle_holds_every_cell_the_recorder_names() -> None:
    assert set(_CELLS) == set(recorder.CELLS)


@pytest.mark.parametrize("name", sorted(_CELLS))
def test_a_wall_made_from_an_instant_is_sparks_wall(name: str, tmp_path: Path) -> None:
    cell = _CELLS[name]
    session = _open(cell, tmp_path)
    try:
        assert recorder.measure(session, functions, cell, tmp_path) == cell["spark"]
    finally:
        session.stop()
