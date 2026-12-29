from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _window_distinct_1_cells as cells
import pytest

from repark import ReparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.window import Window

ORACLE: dict[str, Any] = json.loads(
    Path(__file__).with_name("window_distinct_1_spark_oracle.json").read_text(encoding="utf-8")
)
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS = sorted(SPARK[cells.ANSI_MODES[0]])
CLASS = "AnalysisException:DISTINCT_WINDOW_FUNCTION_UNSUPPORTED"
API_DROPS_DISTINCT = (
    "the DataFrame API's over() builds its window from the aggregate without the DISTINCT, so no "
    "plan carries the DISTINCT this door refuses and the frame answers count(c) where Spark "
    "refuses; on the base as well"
)
SET_KEEPS_DUPLICATES = (
    "F.collect_set(c).over(w) loses its DISTINCT the same way and keeps duplicate values where "
    "Spark answers a set; on the base as well"
)
MIN_KEEPS_DEPARTED = (
    "a moving min keeps a departed value over a frame whose rows are all NULL, where Spark "
    "answers NULL; on the base as well, the frame guard of #1733 repairs it"
)
API_FRAMES = ("whole", "growing", "moving", "range")
DEPARTS: dict[str, str] = {
    **dict.fromkeys(
        [
            f"api/{helper}/{frame}"
            for helper in ("count_distinct", "countDistinct", "count_distinct_two")
            for frame in API_FRAMES
        ]
        + ["api/with_column", "api/in_when", "view/from_frame", "cache/frame"]
        + ["cache/window_over_cache"],
        API_DROPS_DISTINCT,
    ),
    **dict.fromkeys(
        [f"api/kept_collect_set/{frame}" for frame in ("whole", "growing", "moving")],
        SET_KEEPS_DUPLICATES,
    ),
    "edge/kept/plain_min": MIN_KEEPS_DEPARTED,
}
CASES = [
    pytest.param(
        mode,
        key,
        id=f"{mode}-{key}",
        marks=pytest.mark.xfail(strict=True, reason=DEPARTS[key]) if key in DEPARTS else (),
    )
    for mode in cells.ANSI_MODES
    for key in KEYS
]


@pytest.fixture(scope="module")
def found(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    root = tmp_path_factory.mktemp("window-distinct-1")
    data = cells.write(root / "data")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-window-distinct-1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = {
        mode: cells.measure(session, spark_functions, Window, data, mode)
        for mode in cells.ANSI_MODES
    }
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_is_spark_4_1_2_and_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in cells.ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


def test_spark_answers_no_distinct_window_aggregate_and_names_most_by_the_class() -> None:
    for mode in cells.ANSI_MODES:
        refused = [key for key in KEYS if "error" in SPARK[mode][key]]
        kept = [key for key in KEYS if "kept" in key]
        assert set(KEYS) - set(refused) == set(kept), (mode, set(KEYS) - set(refused) - set(kept))
        assert sum(SPARK[mode][key] == {"error": CLASS} for key in refused) > len(refused) // 2


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_cell_answers_or_refuses_as_spark(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    assert found[mode][key] == SPARK[mode][key], (mode, key, found[mode][key], SPARK[mode][key])
