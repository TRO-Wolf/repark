from __future__ import annotations

import json
import struct
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pytest
from _record_spark_distinct_aggregates_1 import ANSI_MODES, FIXTURE, cells, measure

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests

ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS: list[str] = sorted(cells())
CASES = [pytest.param(mode, key, id=f"{mode}-{key}") for mode in ANSI_MODES for key in KEYS]
ULPS = 4
NATIVE_ROWS = (
    "(VALUES (1, CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), "
    "(1, CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), "
    "(1, CAST(2.0 AS DOUBLE), CAST(3.0 AS DOUBLE)), "
    "(1, CAST(4.0 AS DOUBLE), CAST(9.0 AS DOUBLE)), "
    "(2, CAST(5.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), "
    "(2, CAST(5.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), "
    "(2, CAST(7.0 AS DOUBLE), CAST(4.0 AS DOUBLE))) AS t(g, v, w)"
)
NATIVE_IGNORING = {
    "approx_percentile_cont": "approx_percentile_cont(DISTINCT v, 0.5)",
    "corr": "corr(DISTINCT v, w)",
    "covar_pop": "covar_pop(DISTINCT v, w)",
    "covar_samp": "covar_samp(DISTINCT v, w)",
    "nth_value": "nth_value(DISTINCT v, 2)",
    "regr_avgx": "regr_avgx(DISTINCT v, w)",
    "regr_avgy": "regr_avgy(DISTINCT v, w)",
    "regr_count": "regr_count(DISTINCT v, w)",
    "regr_intercept": "regr_intercept(DISTINCT v, w)",
    "regr_r2": "regr_r2(DISTINCT v, w)",
    "regr_slope": "regr_slope(DISTINCT v, w)",
    "regr_sxx": "regr_sxx(DISTINCT v, w)",
    "regr_sxy": "regr_sxy(DISTINCT v, w)",
    "regr_syy": "regr_syy(DISTINCT v, w)",
}
NATIVE_SHAPES = {
    "group": "SELECT g, {call} AS r FROM {rows} GROUP BY g",
    "global": "SELECT {call} AS r FROM {rows}",
    "subquery": "SELECT * FROM (SELECT g, {call} AS r FROM {rows} GROUP BY g) AS s",
    "window": "SELECT g, {call} OVER (PARTITION BY g) AS r FROM {rows}",
}
NATIVE_CASES = [
    pytest.param(name, shape, id=f"{name}-{shape}")
    for name in NATIVE_IGNORING
    for shape in NATIVE_SHAPES
]


def _float(cell: Any) -> float | None:
    if isinstance(cell, str) and cell.lstrip("-").startswith("0x"):
        return float.fromhex(cell)
    return None


def _ordered(value: float) -> int:
    bits = int.from_bytes(struct.pack(">d", value), "big")
    return bits if bits < 2**63 else 2**63 - bits


def _near(found: Any, spark: Any) -> bool:
    if isinstance(found, list) and isinstance(spark, list):
        return len(found) == len(spark) and all(
            _near(mine, theirs) for mine, theirs in zip(found, spark, strict=True)
        )
    mine, theirs = _float(found), _float(spark)
    if mine is None or theirs is None or theirs == 0.0:
        return found == spark
    return abs(_ordered(mine) - _ordered(theirs)) <= ULPS


def _native(sql: str) -> list[dict[str, Any]]:
    return pa.table(PyReparkSession.native().sql(sql)).to_pylist()


@pytest.fixture(scope="module")
def found(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    root = tmp_path_factory.mktemp("spark-distinct-aggregates-1")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-distinct-aggregates-1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = measure(session, spark_functions, root)
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_distinct_aggregate_answers_as_spark(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    mine, theirs = found[mode][key], SPARK[mode][key]
    if "error" in theirs or "error" in mine:
        assert mine == theirs, (mode, key, mine)
        return
    assert _near(mine["value"], theirs["value"]), (mode, key, mine, theirs)


@pytest.mark.parametrize(("name", "shape"), NATIVE_CASES)
def test_the_native_door_refuses_an_aggregate_that_ignores_distinct_by_name(
    name: str, shape: str
) -> None:
    sql = NATIVE_SHAPES[shape].format(call=NATIVE_IGNORING[name], rows=NATIVE_ROWS)
    with pytest.raises(Exception, match=rf"\b{name}\b") as refusal:
        _native(sql)
    assert "DISTINCT" in str(refusal.value), (sql, refusal.value)


def test_the_native_door_keeps_answering_what_honours_distinct() -> None:
    sql = (
        "SELECT g, count(DISTINCT v) AS n, sum(DISTINCT v) AS s, avg(DISTINCT w) AS a, "
        f"regr_count(v, w) AS c, corr(v, w) IS NOT NULL AS r FROM {NATIVE_ROWS} "
        "GROUP BY g ORDER BY g"
    )
    assert _native(sql) == [
        {"g": 1, "n": 3, "s": 7.0, "a": 14.0 / 3.0, "c": 4, "r": True},
        {"g": 2, "n": 2, "s": 12.0, "a": 2.5, "c": 3, "r": True},
    ]
