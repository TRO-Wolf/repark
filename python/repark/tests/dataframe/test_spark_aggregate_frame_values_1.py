from __future__ import annotations

import json
import math
import re
import struct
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
from _spark_aggregate_frame_values_1_stat import REFUSED_COLUMNS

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
NAN_BITS: list[str] = [key for key in KEYS if key.startswith("nan-bits/")]
STAT_REFUSED: list[str] = [
    f"stat-type/{method}/{type_name}" for method in ("corr", "cov") for type_name in REFUSED_COLUMNS
]
NAN_COMPARE = "NAN-COMPARE-SPARK-1: RePark orders a NaN with the sign bit set below every number"
DIVIDE_CLASS = (
    "DIVIDE-BY-ZERO-CLASS-1: the Spark door raises DIVIDE_BY_ZERO as PySparkException where "
    "Spark raises ArithmeticException, for 1/0 as well"
)


def _marks(mode: str, key: str) -> Any:
    if key in USING_MERGED_KEY:
        return pytest.mark.xfail(
            strict=True, reason="a right or full USING join keeps the left key as the merged key"
        )
    if key in STAT_REFUSED:
        return pytest.mark.xfail(
            strict=True,
            reason="RePark refuses at planning with AnalysisException where Spark raises "
            "IllegalArgumentException",
        )
    if key == "nan-sign/sql/compare-input":
        return pytest.mark.xfail(strict=True, reason=NAN_COMPARE)
    return ()


def _nan_folded(value: Any) -> Any:
    if isinstance(value, list):
        return [_nan_folded(item) for item in value]
    if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{16}", value):
        return "nan" if math.isnan(struct.unpack(">d", bytes.fromhex(value))[0]) else value
    return value


def _condition_only(value: Any) -> Any:
    if isinstance(value, str) and value.endswith(":DIVIDE_BY_ZERO"):
        return "DIVIDE_BY_ZERO"
    return value


def _compared(key: str, answer: dict[str, Any]) -> dict[str, Any]:
    if key in ANSI_DIVIDE:
        return {name: _condition_only(value) for name, value in answer.items()}
    if key not in NAN_BITS:
        return answer
    return {name: _nan_folded(value) for name, value in answer.items()}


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
    expected = _compared(key, SPARK[mode][key])
    assert _compared(key, found[mode][key]) == expected, (mode, key, found[mode][key])


@pytest.mark.parametrize("key", NAN_BITS)
@pytest.mark.xfail(strict=True, reason=f"{NAN_COMPARE}, so the kernels return the canonical NaN")
def test_a_kernel_nan_keeps_sparks_bits(found: dict[str, dict[str, Any]], key: str) -> None:
    assert found["true"][key] == SPARK["true"][key], (key, found["true"][key])


@pytest.mark.parametrize("key", ANSI_DIVIDE)
@pytest.mark.xfail(strict=True, reason=DIVIDE_CLASS)
def test_a_divide_by_zero_raises_sparks_exception_class(
    found: dict[str, dict[str, Any]], key: str
) -> None:
    assert found["true"][key] == SPARK["true"][key], (key, found["true"][key])


@pytest.mark.parametrize(("mode", "key"), [(m, k) for m in ANSI_MODES for k in STAT_REFUSED])
def test_a_non_numeric_stat_column_is_refused(
    found: dict[str, dict[str, Any]], mode: str, key: str
) -> None:
    assert "error" in SPARK[mode][key], (mode, key, SPARK[mode][key])
    assert "error" in found[mode][key], (mode, key, found[mode][key])
