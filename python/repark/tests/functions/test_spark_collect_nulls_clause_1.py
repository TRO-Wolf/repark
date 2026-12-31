from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from _record_spark_collect_nulls_clause_1 import ANSI_MODES, FIXTURE, answer, cells, measure

import repark
from repark import ReparkSession, Window
from repark import functions as native_functions
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.window import Window as SparkWindow

ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS: list[str] = sorted(cells())
PLAIN_FORM = (
    "the DataFrame API writes F.collect_list and F.collect_set as array_agg(x) IGNORE NULLS "
    "text, so the plain form is not refused yet"
)
NOT_SEATED = (
    "the rule that refuses the clause on the Spark door would join the analyzer rule lists "
    "that crates/repark-spark/src/extension/tests.rs and "
    "crates/repark-spark/src/router/shadow/bridge/tests.rs pin, files of open pull request #1736"
)
UNREFUSED = {
    f"{road}/{call}"
    for call in ("array_agg_distinct", "collect_list")
    for road in ("sql/group", "sql/global", "expr/group", "expr/over", "select_expr/global")
} | {"sql/over/collect_list"}


def marks(key: str) -> Any:
    if key.endswith("/array_agg"):
        return pytest.mark.xfail(strict=True, reason=PLAIN_FORM)
    if key in UNREFUSED:
        return pytest.mark.xfail(strict=True, reason=NOT_SEATED)
    return ()


CASES = [
    pytest.param(mode, key, id=f"{mode}-{key}", marks=marks(key))
    for mode in ANSI_MODES
    for key in KEYS
]
NATIVE_BASE = (
    "SELECT * FROM (VALUES (1, 1, 1, true), (1, 2, 2, false), (1, CAST(NULL AS INT), 3, false), "
    "(2, 5, 1, false)) AS t(g, v, o, f)"
)
FRAME = "PARTITION BY g ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"
NATIVE_CELLS: dict[str, tuple[str, Callable[[Any], Any]]] = {
    "filter/over": (
        f"SELECT g, o, array_agg(v) FILTER (WHERE f) OVER ({FRAME}) AS r FROM ({NATIVE_BASE}) t",
        lambda frame: frame.select(
            "g",
            "o",
            native_functions.expr("array_agg(v) FILTER (WHERE f)")
            .over(Window.partitionBy("g").orderBy("o").rowsBetween(-1, 0))
            .alias("r"),
        ),
    ),
    "filter/group": (
        f"SELECT g, array_agg(v) FILTER (WHERE f) AS r FROM ({NATIVE_BASE}) t GROUP BY g",
        lambda frame: frame.groupBy("g").agg(
            native_functions.expr("array_agg(v) FILTER (WHERE f)").alias("r")
        ),
    ),
    "ignore_nulls/group": (
        f"SELECT g, array_agg(v) IGNORE NULLS AS r FROM ({NATIVE_BASE}) t GROUP BY g",
        lambda frame: frame.groupBy("g").agg(
            native_functions.expr("array_agg(v) IGNORE NULLS").alias("r")
        ),
    ),
    "distinct/group": (
        f"SELECT g, stddev(DISTINCT v) AS r, count(v) AS n FROM ({NATIVE_BASE}) t GROUP BY g",
        lambda frame: frame.groupBy("g").agg(
            native_functions.expr("stddev(DISTINCT v)").alias("r"),
            native_functions.count("v").alias("n"),
        ),
    ),
    "distinct/global": (
        f"SELECT stddev(DISTINCT v) AS r, count(v) AS n FROM ({NATIVE_BASE}) t",
        lambda frame: frame.agg(
            native_functions.expr("stddev(DISTINCT v)").alias("r"),
            native_functions.count("v").alias("n"),
        ),
    ),
    "distinct/over": (
        f"SELECT g, o, stddev(DISTINCT v) OVER (PARTITION BY g) AS r FROM ({NATIVE_BASE}) t",
        lambda frame: frame.select(
            "g",
            "o",
            native_functions.expr("stddev(DISTINCT v)").over(Window.partitionBy("g")).alias("r"),
        ),
    ),
    "distinct/two": (
        f"SELECT g, var_samp(DISTINCT v) AS r, var_pop(DISTINCT o) AS q FROM ({NATIVE_BASE}) t "
        "GROUP BY g",
        lambda frame: frame.groupBy("g").agg(
            native_functions.expr("var_samp(DISTINCT v)").alias("r"),
            native_functions.expr("var_pop(DISTINCT o)").alias("q"),
        ),
    ),
}
NATIVE_REFUSALS = {"distinct/group", "distinct/global", "distinct/over"}


@pytest.fixture(scope="module")
def found() -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-collect-nulls-clause-1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = measure(session, spark_functions, SparkWindow)
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_collect_with_the_nulls_clause_answers_or_refuses_as_spark(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    assert found[mode][key] == SPARK[mode][key], (mode, key, found[mode][key])


@pytest.mark.parametrize("name", sorted(NATIVE_CELLS))
def test_the_native_api_road_answers_what_native_sql_answers(name: str) -> None:
    sql, api = NATIVE_CELLS[name]
    expected = answer(lambda: repark.sql(sql))
    assert ("error" in expected) == (name in NATIVE_REFUSALS), expected
    assert answer(lambda: api(repark.sql(NATIVE_BASE))) == expected, name
