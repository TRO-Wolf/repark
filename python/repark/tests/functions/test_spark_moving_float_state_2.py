from __future__ import annotations

import json
import math
import struct
from collections.abc import Iterator
from fractions import Fraction
from typing import Any

import pyarrow as pa
import pytest
from _record_spark_moving_float_state_2 import (
    ANSI_MODES,
    CELLS,
    FIXTURE,
    exact_answers,
    frame_rows,
    measure,
    native,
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
NATIVE = [key for key in KEYS if native(key) is not None]
SPARK_DIGITS_WIDTH = 60


def _number(cell: Any) -> float | None:
    return None if cell is None else float.fromhex(cell["hex"])


def _summed(key: str) -> bool:
    return any(call.startswith(("sum(", "avg(", "try_")) for call, _ in CELLS[key][1])


def _near(found: Any, spark: Any, bar: float) -> bool:
    if found is None or spark is None:
        return found is None and spark is None
    mine, theirs = _number(found), _number(spark)
    if math.isnan(theirs) or math.isnan(mine):
        return math.isnan(theirs) and math.isnan(mine)
    if theirs == 0.0 or math.isinf(theirs):
        return found["hex"] == spark["hex"]
    same_sign = math.copysign(1.0, mine) == math.copysign(1.0, theirs)
    return same_sign and abs(mine - theirs) <= bar * abs(theirs)


def _ordered(value: float) -> int:
    bits = int.from_bytes(struct.pack(">d", value), "big")
    return bits if bits < 2**63 else 2**63 - bits


def _exactly(key: str, found: dict[str, Any], spark: dict[str, Any]) -> list[str]:
    misses = []
    exact = exact_answers(key)
    for row, (mine, theirs) in enumerate(zip(found["rows"], spark["rows"], strict=True)):
        if _summed(key) and len(frame_rows(key, row)) <= SPARK_DIGITS_WIDTH:
            if mine != theirs:
                misses.append(f"row {row}: {mine} where Spark's digits are {theirs}")
            continue
        expected = exact[row]
        value = _number(mine[1])
        if expected is None or value is None:
            if expected is not value:
                misses.append(f"row {row}: {value} where the exact answer is {expected}")
            continue
        limit = 0 if _summed(key) else 4
        if _ordered(value) - _ordered(expected) not in range(-limit, limit + 1):
            misses.append(f"row {row}: {value!r} where the exact answer is {expected!r}")
        spark_value = _number(theirs[1])
        if spark_value is not None and abs(spark_value - expected) < abs(value - expected):
            misses.append(f"row {row}: Spark's {spark_value!r} is nearer {expected!r}")
    return misses


def _agrees(key: str, found: dict[str, Any], spark: dict[str, Any]) -> list[str]:
    if "error" in spark or "error" in found:
        same = found.get("error") == spark.get("error")
        return [] if same else [f"{found} where Spark answers {spark}"]
    policy = CELLS[key][0]
    if len(found["rows"]) != len(spark["rows"]):
        return [f"{len(found['rows'])} rows where Spark answers {len(spark['rows'])}"]
    if policy == "exact":
        return _exactly(key, found, spark)
    bar = 1e-12 if _summed(key) else 1e-9
    misses = []
    for mine, theirs in zip(found["rows"], spark["rows"], strict=True):
        for column, (value, expected) in enumerate(zip(mine, theirs, strict=True)):
            agreed = (
                value == expected
                if policy == "bits" or column == 0
                else _near(value, expected, bar)
            )
            if not agreed:
                misses.append(f"column {column}: {value} where Spark answers {expected}")
    return misses


@pytest.fixture(scope="module")
def found() -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-moving-float-state-2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    answers = {mode: measure(session, mode) for mode in ANSI_MODES}
    session.stop()
    _reset_active_session_for_tests()
    yield answers


@pytest.fixture(scope="module")
def native_found() -> dict[str, Any]:
    door = PyReparkSession.native()
    answers: dict[str, Any] = {}
    for key in NATIVE:
        try:
            table = pa.table(door.sql(native(key)))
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
def test_a_moving_frame_answers_as_spark_or_exactly(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    misses = _agrees(key, found[mode][key], SPARK[mode][key])
    assert not misses, (mode, key, misses[:4])


@pytest.mark.parametrize("key", NATIVE)
def test_the_native_door_answers_as_spark_with_ansi_off_or_exactly(
    native_found: dict[str, Any], key: str
) -> None:
    misses = _agrees(key, native_found[key], SPARK["false"][key])
    assert not misses, (key, misses[:4])


def test_a_frame_wider_than_the_old_cliff_answers_the_exact_sum_in_every_row() -> None:
    count, width = 95_000, 90_000
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-moving-float-state-2-cliff")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.range(count).createOrReplaceTempView("ids")
    table = session.sql(
        f"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN {width - 1} PRECEDING AND CURRENT "
        "ROW) AS r FROM (SELECT id, 64.0D + CAST((id * 2654435761) % 8388608 AS DOUBLE) / "
        "131072.0D + CAST((id * 40503) % 8388608 AS DOUBLE) / 8796093022208.0D AS x FROM ids) "
        "AS q ORDER BY id"
    ).toArrow()
    session.stop()
    _reset_active_session_for_tests()
    found = table.column("r").to_pylist()
    scaled = [
        64 * 2**43 + ((row * 2654435761) % 2**23) * 2**26 + (row * 40503) % 2**23
        for row in range(count)
    ]
    prefix = [0]
    for value in scaled:
        prefix.append(prefix[-1] + value)
    misses = []
    for row, value in enumerate(found):
        start = max(0, row + 1 - width)
        if row < SPARK_DIGITS_WIDTH:
            expected = 0.0
            for unit in scaled[start : row + 1]:
                expected += float(Fraction(unit, 2**43))
        else:
            expected = float(Fraction(prefix[row + 1] - prefix[start], 2**43))
        if value != expected:
            misses.append((row, value, expected))
    assert not misses, misses[:4]
