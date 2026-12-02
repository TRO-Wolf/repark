from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _store_string_assign_1 import load_cells, replay

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("store_string_assign_1")

CELLS = load_cells()
LTZ = "TIMESTAMP_LTZ"
NTZ_CELLS = sorted(key for key, cell in CELLS.items() if cell.get("timestamp_type", LTZ) != LTZ)
LTZ_CELLS = sorted(set(CELLS) - set(NTZ_CELLS))


def open_session(tmp_path: Path, timestamp_type: str) -> Iterator[Any]:
    _reset_active_session_for_tests()
    spark = (
        ReparkSession.builder.appName("store-string-assign-1")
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


def test_the_pins_cover_every_family_guard_and_shape_the_unit_names() -> None:
    groups = {cell["group"] for cell in CELLS.values()}
    assert groups == {
        "family",
        "f1_ntz",
        "f3_union",
        "f4_nested",
        "f5_setop",
        "fa_nested_leaf",
        "fb_cte_setop",
        "fc_null_first",
        "g1",
        "g2",
        "g3",
        "g4",
        "multi_row",
        "text_beside",
    }


@pytest.mark.parametrize("key", LTZ_CELLS)
def test_the_cell_answers_as_spark(session: Any, key: str) -> None:
    cell = CELLS[key]
    got = replay(session, cell, "ice.g.pin")
    want = cell["spark"]
    assert (got["stored"], got["rows"]) == (want["stored"], want["rows"]), key


@pytest.mark.parametrize("key", NTZ_CELLS)
def test_the_cell_answers_as_spark_in_an_ntz_session(ntz_session: Any, key: str) -> None:
    cell = CELLS[key]
    got = replay(ntz_session, cell, "ice.g.pin")
    want = cell["spark"]
    assert (got["stored"], got["rows"]) == (want["stored"], want["rows"]), key
