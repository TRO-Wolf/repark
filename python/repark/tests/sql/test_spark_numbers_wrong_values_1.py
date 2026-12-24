from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from _record_spark_numbers_wrong_values_1 import (
    ANSI_MODES,
    CATALOG,
    FIXTURE,
    cells,
    measure,
    role,
)

from repark import ReparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("spark_numbers_wrong_values_1")
ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
CELLS = {cell.key: cell for cell in cells()}
CASES = [
    pytest.param(mode, key, id=f"{mode}-{CELLS[key].cause}-{role(CELLS[key], mode)}-{key}")
    for mode in ANSI_MODES
    for key in sorted(CELLS)
    if role(CELLS[key], mode)
]


@pytest.fixture(scope="module")
def found(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    root = tmp_path_factory.mktemp("spark-numbers-wrong-values-1")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-numbers-wrong-values-1")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(root / "warehouse"))
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )
    answers = {mode: measure(session, spark_functions, root, mode) for mode in ANSI_MODES}
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_holds_every_cell_of_every_mode() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        expected = sorted(key for key, cell in CELLS.items() if role(cell, mode))
        assert sorted(SPARK[mode]) == expected


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_cell_answers_as_spark(found: dict[str, dict[str, Any]], mode: str, key: str) -> None:
    assert found[mode][key] == SPARK[mode][key], (mode, key, found[mode][key])
