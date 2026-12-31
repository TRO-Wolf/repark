from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from _record_spark_concat_ws_array_1 import ANSI_MODES, FIXTURE, answer, cells, measure

import repark
from repark import ReparkSession
from repark import functions as native_functions
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests

ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS: list[str] = sorted(cells())
CASES = [pytest.param(mode, key, id=f"{mode}-{key}") for mode in ANSI_MODES for key in KEYS]
NATIVE_BASE = (
    "SELECT * FROM (VALUES (1, 'a', 'b'), (2, CAST(NULL AS VARCHAR), 'c'), "
    "(3, '', CAST(NULL AS VARCHAR))) AS t(i, s, s2)"
)
NATIVE_CALLS: dict[str, tuple[str, Callable[[], Any]]] = {
    "array": (
        "concat_ws('|', make_array(s, 'k'))",
        lambda: native_functions.concat_ws("|", native_functions.expr("make_array(s, 'k')")),
    ),
    "array_with_null": (
        "concat_ws('-', make_array(s, CAST(NULL AS VARCHAR)), s2)",
        lambda: native_functions.concat_ws(
            "-", native_functions.expr("make_array(s, CAST(NULL AS VARCHAR))"), "s2"
        ),
    ),
    "strings": (
        "concat_ws('|', s, s2, 'k')",
        lambda: native_functions.concat_ws("|", "s", "s2", native_functions.lit("k")),
    ),
}
NATIVE_CASES = [
    pytest.param(name, road, id=f"{name}-{road}")
    for name in NATIVE_CALLS
    for road in ("expr", "api")
]


@pytest.fixture(scope="module")
def found() -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-concat-ws-array-1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = measure(session, spark_functions)
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_concat_ws_answers_as_spark_on_every_road(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    assert found[mode][key] == SPARK[mode][key], (mode, key, found[mode][key])


@pytest.mark.parametrize(("name", "road"), NATIVE_CASES)
def test_the_native_door_keeps_what_native_sql_answers(name: str, road: str) -> None:
    text, api = NATIVE_CALLS[name]
    expected = answer(lambda: repark.sql(f"SELECT i, {text} AS r FROM ({NATIVE_BASE}) AS t"))
    frame = repark.sql(NATIVE_BASE)
    column = native_functions.expr(text) if road == "expr" else api()
    assert "rows" in expected, expected
    assert answer(lambda: frame.select("i", column.alias("r"))) == expected, (name, road)
