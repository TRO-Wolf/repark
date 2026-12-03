from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _store_string_assign_1 import replay

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("store_string_assign_1")

ORACLE_PATH = Path(__file__).with_name("store_string_assign_1_spark_oracle.json")
CELLS = json.loads(ORACLE_PATH.read_text(encoding="utf-8"))["part2"]
LTZ = "TIMESTAMP_LTZ"
NTZ_CELLS = sorted(key for key, cell in CELLS.items() if cell["timestamp_type"] != LTZ)
MAIN_CELLS = sorted(key for key, cell in CELLS.items() if "main" in cell)
LTZ_CELLS = sorted(set(CELLS) - set(NTZ_CELLS) - set(MAIN_CELLS))


def open_session(tmp_path: Path, timestamp_type: str) -> Iterator[Any]:
    _reset_active_session_for_tests()
    spark = (
        ReparkSession.builder.appName("store-string-assign-1-part2")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(tmp_path / "warehouse"))
        .config("spark.sql.timestampType", timestamp_type)
        .getOrCreate()
    )
    yield spark
    spark.stop()
    _reset_active_session_for_tests()


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    yield from open_session(tmp_path, LTZ)


@pytest.fixture
def ntz_session(tmp_path: Path) -> Iterator[Any]:
    yield from open_session(tmp_path, "TIMESTAMP_NTZ")


def test_the_part2_pins_cover_the_narrowing_seat_c_and_the_controls() -> None:
    assert {cell["group"] for cell in CELLS.values()} == {
        "control",
        "given_back",
        "kept",
        "kept_ntz",
        "kept_rtntz",
        "narrowed",
        "seat_c",
    }
    seat_c = {cell["ansi"] for cell in CELLS.values() if cell["group"] == "seat_c"}
    assert seat_c == {"true", "false"}


@pytest.mark.parametrize("key", LTZ_CELLS)
def test_the_part2_cell_answers_as_spark(session: Any, key: str) -> None:
    cell = CELLS[key]
    got = replay(session, cell, "ice.g.pin2")
    want = cell["spark"]
    assert (got["stored"], got["rows"]) == (want["stored"], want["rows"]), key


@pytest.mark.parametrize("key", NTZ_CELLS)
def test_the_part2_cell_answers_as_spark_in_an_ntz_session(ntz_session: Any, key: str) -> None:
    cell = CELLS[key]
    got = replay(ntz_session, cell, "ice.g.pin2")
    want = cell["spark"]
    assert (got["stored"], got["rows"]) == (want["stored"], want["rows"]), key


@pytest.mark.parametrize("key", MAIN_CELLS)
def test_the_part2_cell_keeps_mains_refusal_where_spark_stores(session: Any, key: str) -> None:
    cell = CELLS[key]
    session.conf.set("spark.sql.timestampType", cell.get("runtime_timestamp_type", LTZ))
    got = replay(session, cell, "ice.g.pin2")
    want = cell["main"]
    assert cell["spark"]["stored"] and not want["stored"], key
    assert (got["stored"], got["rows"]) == (want["stored"], want["rows"]), key
