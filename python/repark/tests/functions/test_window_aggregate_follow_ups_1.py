from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _window_aggregate_follow_ups_1_cells as cells
import pytest

import repark
from repark import ReparkSession
from repark import functions as native_functions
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
NATIVE_ROWS = (
    "SELECT CAST(i AS BIGINT) AS i, CAST(g AS BIGINT) AS g, CAST(v AS BIGINT) AS v, f FROM (VALUES "
    "(1, 1, 5, TRUE), (2, 1, 5, FALSE), (3, 1, 7, FALSE), (4, 1, NULL, TRUE), "
    "(5, 2, 1, TRUE), (6, 2, 3, NULL), (7, 2, NULL, FALSE)) AS t(i, g, v, f)"
)
NATIVE_SET = "array_agg(DISTINCT v) FILTER (WHERE f) IGNORE NULLS"
NATIVE_FRAMES: dict[str, tuple[str, Any, dict[int, list[int]]]] = {
    "whole_partition": (
        "PARTITION BY g",
        lambda window: window.partitionBy("g"),
        {1: [5], 2: [5], 3: [5], 4: [5], 5: [1], 6: [1], 7: [1]},
    ),
    "every_row": ("", lambda window: window.partitionBy(), {i: [1, 5] for i in range(1, 8)}),
    "moving_where_a_row_passes": (
        "PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
        lambda window: window.partitionBy("g").orderBy("i").rowsBetween(-1, 0),
        {1: [5], 2: [5], 5: [1], 6: [1]},
    ),
}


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


@pytest.mark.parametrize("frame", sorted(NATIVE_FRAMES))
def test_the_native_api_road_keeps_the_filter_of_a_distinct_array_agg_ignoring_nulls(
    frame: str,
) -> None:
    spec, over, expected = NATIVE_FRAMES[frame]
    rows = repark.sql(NATIVE_ROWS)
    by_sql = repark.sql(
        f"SELECT i, array_sort({NATIVE_SET} OVER ({spec})) AS r FROM ({NATIVE_ROWS}) AS pc"
    ).collect()
    by_api = rows.select(
        "i",
        native_functions.array_sort(native_functions.expr(NATIVE_SET).over(over(Window))).alias(
            "r"
        ),
    ).collect()
    assert {row[0]: row[1] for row in by_sql if row[0] in expected} == expected
    assert {row[0]: row[1] for row in by_api if row[0] in expected} == expected
