from __future__ import annotations

import json
import math
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _record_spark_range_frame_gap_1 import (
    ANSI_MODES,
    CATALOG,
    FIXTURE,
    WRITES,
    ZONED,
    ZONES,
    cells,
    measure,
    native_cells,
    outcome,
    pin_table,
    rendered,
)

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.window import Window

ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
SPARK: dict[str, dict[str, Any]] = ORACLE["modes"]
KEYS: list[str] = sorted(
    [cell["key"] for cell in cells()]
    + [f"write/{write}" for write in WRITES]
    + [f"zone/{zone}/{name}" for zone in ZONES for name in ZONED]
)
NATIVE_KEYS: list[str] = [cell["key"] for cell in native_cells()]
EMPTY_LIST = (
    "RG0's O7 and O8: SQL array_agg answers NULL over a frame that holds no row and keeps a NULL "
    "element, where Spark answers [] and drops it"
)
CALENDAR_DAY = (
    "a DAY bound over a TIMESTAMP key is 24 hours on RePark and a calendar day in the session "
    "zone on Spark, so frames differ across New York's DST change, also for frames that hold "
    "the current row"
)
DEPARTS: dict[str, str] = {
    **{
        f"sql/array_agg/{frame}/{order}": EMPTY_LIST
        for frame in ("before", "after")
        for order in ("asc", "desc")
    },
    "zone/America/New_York/ts-days-before": CALENDAR_DAY,
    "zone/America/New_York/ts-days-desc": CALENDAR_DAY,
}


def _marks(key: str) -> Any:
    reason = DEPARTS.get(key)
    return pytest.mark.xfail(strict=True, reason=reason) if reason else ()


def _close(found: Any, expected: Any) -> bool:
    if isinstance(expected, float) and isinstance(found, float):
        return math.isclose(found, expected, rel_tol=1e-9, abs_tol=1e-12)
    if isinstance(expected, list) and isinstance(found, list):
        return len(found) == len(expected) and all(
            _close(one, other) for one, other in zip(found, expected, strict=True)
        )
    if isinstance(expected, dict) and isinstance(found, dict):
        return found.keys() == expected.keys() and all(
            _close(found[name], expected[name]) for name in expected
        )
    return type(found) is type(expected) and found == expected


CASES = [
    pytest.param(mode, key, id=f"{mode}-{key}", marks=_marks(key))
    for mode in ANSI_MODES
    for key in KEYS
]
NATIVE_CASES = [pytest.param(key, id=key, marks=_marks(key)) for key in NATIVE_KEYS]


@pytest.fixture(scope="module")
def found(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    root = tmp_path_factory.mktemp("spark-range-frame-gap-1")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-spark-range-frame-gap-1")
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


@pytest.fixture(scope="module")
def native_found(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    path = tmp_path_factory.mktemp("spark-range-frame-gap-1-native") / "pin.parquet"
    pq.write_table(pin_table(), path)
    native = PyReparkSession.native()
    native.create_or_replace_temp_view("pin", native.read_parquet(str(path)))
    answers: dict[str, Any] = {}
    for cell in native_cells():
        try:
            table = pa.table(native.sql(cell["sql"]))
        except Exception as error:
            answers[cell["key"]] = {"error": outcome(error)}
            continue
        answers[cell["key"]] = rendered([list(row.values()) for row in table.to_pylist()])
    return answers


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_cell_answers_as_spark(found: dict[str, dict[str, Any]], mode: str, key: str) -> None:
    expected = SPARK[mode][key]
    assert _close(found[mode][key], expected), (mode, key, found[mode][key], expected)


@pytest.mark.parametrize("key", NATIVE_CASES)
def test_a_native_door_cell_answers_as_spark(native_found: dict[str, Any], key: str) -> None:
    expected = SPARK["true"][key.replace("native/", "sql/", 1)]
    assert _close(native_found[key], expected), (key, native_found[key], expected)
