from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _store_timestamp_utc_1_cells import BUILDS, build_cells, cells_of_build, run_cell

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

FIXTURE = Path(__file__).with_name("store_timestamp_utc_1_spark_oracle.json")
ORACLE: dict[str, dict[str, Any]] = json.loads(FIXTURE.read_text(encoding="utf-8"))["cells"]
CELLS = build_cells()


@pytest.fixture(scope="module")
def stored(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    warehouse = tmp_path_factory.mktemp("store-timestamp-utc-1") / "ice"
    answers: dict[str, Any] = {}
    for build, kind in BUILDS.items():
        _reset_active_session_for_tests()
        session = (
            ReparkSession.builder.appName("store-timestamp-utc-1")
            .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.ice.type", "hadoop")
            .config("spark.sql.catalog.ice.warehouse", str(warehouse))
            .config("spark.sql.timestampType", kind)
            .getOrCreate()
        )
        made: set[str] = set()
        for key, cell in cells_of_build(build).items():
            answers[key] = run_cell(session, cell, made)
        session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_fixture_covers_every_cell() -> None:
    assert set(ORACLE) == set(CELLS)


def test_card_lines_are_the_ntz_build_gap_literals() -> None:
    lines = sorted(key for key, cell in CELLS.items() if cell.card_line)
    assert len(lines) == 12
    assert all(ORACLE[key]["expect"] == "head" for key in lines)
    assert all(ORACLE[key]["expect"] == "spark" for key in CELLS if key not in lines)


@pytest.mark.parametrize("key", sorted(CELLS))
def test_store_matches_the_recorded_answer(stored: dict[str, Any], key: str) -> None:
    recorded = ORACLE[key]
    assert stored[key] == recorded[recorded["expect"]]
