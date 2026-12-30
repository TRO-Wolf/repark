from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _window_aggregate_follow_ups_1_cells as cells
import pytest

from repark import ReparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.window import Window

ORACLE: dict[str, Any] = json.loads(
    Path(__file__)
    .with_name("window_aggregate_follow_ups_1_spark_oracle.json")
    .read_text(encoding="utf-8")
)
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS = sorted(SPARK[cells.ANSI_MODES[0]])
CASES = [pytest.param(mode, key, id=f"{mode}-{key}") for mode in cells.ANSI_MODES for key in KEYS]


@pytest.fixture(scope="module")
def found() -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-window-aggregate-follow-ups-1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = {
        mode: cells.measure(session, spark_functions, Window, mode) for mode in cells.ANSI_MODES
    }
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_is_spark_4_1_2_and_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in cells.ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_each_cell_answers_or_refuses_as_spark_does(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    assert found[mode][key] == SPARK[mode][key]
