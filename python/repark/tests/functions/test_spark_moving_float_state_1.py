from __future__ import annotations

import json
import math
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pytest
from _record_spark_moving_float_state_1 import (
    ANSI_MODES,
    CELLS,
    FIXTURE,
    exact,
    measure,
    native_statement,
    outcome,
    rows,
)

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark.session import _reset_active_session_for_tests

ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS = sorted(CELLS)
CASES = [pytest.param(mode, key, id=f"{mode}-{key}") for mode in ANSI_MODES for key in KEYS]


def _agrees(found: Any, expected: Any, bits: bool) -> bool:
    if isinstance(expected, dict) and "hex" in expected:
        if not (isinstance(found, dict) and "hex" in found):
            return False
        if bits:
            return found["hex"] == expected["hex"]
        spark, mine = float.fromhex(expected["hex"]), float.fromhex(found["hex"])
        if math.isnan(spark) or math.isnan(mine):
            return math.isnan(spark) and math.isnan(mine)
        if spark == 0.0 or math.isinf(spark):
            return found["hex"] == expected["hex"]
        same_sign = math.copysign(1.0, mine) == math.copysign(1.0, spark)
        return same_sign and abs(mine - spark) <= 1e-9 * abs(spark)
    return found == expected


def _cell_agrees(found: dict[str, Any], expected: dict[str, Any], bits: bool) -> bool:
    if "error" in expected or "error" in found:
        return found.get("error") == expected.get("error")
    return len(found["rows"]) == len(expected["rows"]) and all(
        len(mine) == len(spark)
        and all(_agrees(m, s, bits) for m, s in zip(mine, spark, strict=True))
        for mine, spark in zip(found["rows"], expected["rows"], strict=True)
    )


@pytest.fixture(scope="module")
def found() -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-moving-float-state-1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = {mode: measure(session, mode) for mode in ANSI_MODES}
    session.stop()
    _reset_active_session_for_tests()
    yield answers


@pytest.fixture(scope="module")
def native_found() -> dict[str, Any]:
    native = PyReparkSession.native()
    answers: dict[str, Any] = {}
    for key in KEYS:
        try:
            table = pa.table(native.sql(native_statement(key)))
        except Exception as error:
            answers[key] = {"error": outcome(error)}
            continue
        answers[key] = rows([list(row.values()) for row in table.to_pylist()])
    return answers


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_moving_frame_answers_as_spark(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    expected = SPARK[mode][key]
    assert _cell_agrees(found[mode][key], expected, exact(key)), (mode, key, found[mode][key])


def test_the_two_modes_differ_only_where_corr_divides_by_zero() -> None:
    assert [key for key in KEYS if SPARK["true"][key] != SPARK["false"][key]] == ["control/corr"]


@pytest.mark.parametrize("key", KEYS)
def test_a_moving_frame_answers_as_spark_on_the_native_door(
    native_found: dict[str, Any], key: str
) -> None:
    expected = SPARK["false"][key]
    assert _cell_agrees(native_found[key], expected, exact(key)), (key, native_found[key])
