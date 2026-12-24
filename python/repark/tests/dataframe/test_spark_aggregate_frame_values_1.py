from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from _record_spark_aggregate_frame_values_1 import (
    ANSI_MODES,
    CATALOG,
    FIXTURE,
    WRITES,
    cells,
    measure,
)

from repark import ReparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.window import Window

ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS: list[str] = sorted(
    {key for key, _shape, _build in cells()} | {f"write/{name}" for name in WRITES}
)
ANSI_DIVIDE: list[str] = [key for key in KEYS if "DIVIDE_BY_ZERO" in json.dumps(SPARK["true"][key])]
USING_MERGED_KEY: frozenset[str] = frozenset(
    {"join/right", "join/full", "join/full-select", "join/right-outer", "write/join"}
)


def _marks(mode: str, key: str) -> Any:
    if key in USING_MERGED_KEY:
        return pytest.mark.xfail(
            strict=True, reason="a right or full USING join keeps the left key as the merged key"
        )
    if mode == "true" and key in ANSI_DIVIDE:
        return pytest.mark.xfail(
            strict=True, reason="Spark raises DIVIDE_BY_ZERO under ANSI where RePark answers"
        )
    return ()


CASES = [
    pytest.param(mode, key, id=f"{mode}-{key}", marks=_marks(mode, key))
    for mode in ANSI_MODES
    for key in KEYS
]


@pytest.fixture(scope="module")
def found(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    root = tmp_path_factory.mktemp("spark-aggregate-frame-values-1")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-aggregate-frame-values-1")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(root / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = {mode: measure(session, spark_functions, Window, root, mode) for mode in ANSI_MODES}
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS
    assert ANSI_DIVIDE


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_cell_answers_as_spark(found: dict[str, dict[str, Any]], mode: str, key: str) -> None:
    assert found[mode][key] == SPARK[mode][key], (mode, key, found[mode][key])


@pytest.mark.parametrize("key", ANSI_DIVIDE)
def test_an_ansi_divide_cell_answers_what_spark_answers_without_ansi(
    found: dict[str, dict[str, Any]], key: str
) -> None:
    assert found["true"][key] == SPARK["false"][key], (key, found["true"][key])
