from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import _record_ntz_instant_constant_1 as recorder
import pytest

from repark import ReparkSession
from repark.spark import functions

_CELLS: dict[str, Any] = json.loads(recorder.ORACLE_PATH.read_text(encoding="utf-8"))["cells"]


def _open(cell: dict[str, Any], warehouse: Path) -> ReparkSession:
    builder = (
        ReparkSession.builder.appName("ntz-instant-constant-1")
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
def test_an_instant_constant_beside_a_wall_takes_sparks_answer(name: str, tmp_path: Path) -> None:
    cell = _CELLS[name]
    session = _open(cell, tmp_path)
    try:
        assert recorder.measure(session, functions, cell, tmp_path) == cell["spark"]
    finally:
        session.stop()
