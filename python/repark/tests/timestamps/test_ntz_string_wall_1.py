from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import _record_ntz_string_wall_1 as recorder
import pytest

from repark import ReparkSession
from repark.spark import functions

_CELLS: dict[str, Any] = json.loads(recorder.ORACLE_PATH.read_text(encoding="utf-8"))["cells"]


def _open(cell: dict[str, Any], warehouse: Path) -> ReparkSession:
    builder = (
        ReparkSession.builder.appName("ntz-string-wall-1")
        .config("spark.sql.session.timeZone", cell["zone"])
        .config("spark.sql.ansi.enabled", cell["ansi"])
    )
    if cell["session"] == "blt":
        builder = builder.config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    session = builder.getOrCreate()
    if cell["session"] == "rt":
        session.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
    session.register_memory_catalog("sc", str(warehouse))
    return session


def test_the_oracle_holds_only_cells_the_recorder_names() -> None:
    assert set(_CELLS) <= set(recorder.CELLS)
    assert {cell["session"] for cell in _CELLS.values()} == set(recorder.KINDS)


@pytest.mark.parametrize("name", sorted(_CELLS))
def test_an_ntz_string_cast_answers_sparks_wall(name: str, tmp_path: Path) -> None:
    cell = _CELLS[name]
    session = _open(cell, tmp_path)
    try:
        assert recorder.measure(session, functions, cell, tmp_path) == cell["spark"]
    finally:
        session.stop()
