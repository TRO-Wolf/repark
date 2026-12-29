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
    DISTINCT_TWINS,
    FIXTURE,
    FRAMES,
    ORDERS,
    RESIDUE_WRITES,
    REVERSED,
    STORES,
    TABLES,
    WRITES,
    ZONED,
    ZONES,
    cells,
    measure,
    native_cells,
    outcome,
    rendered,
    reversed_sql,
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
    + [f"write/{write}" for write in (*WRITES, *STORES, *RESIDUE_WRITES)]
    + [f"zone/{zone}/{name}" for zone in ZONES for name in ZONED]
)
NATIVE_KEYS: list[str] = [cell["key"] for cell in native_cells()]
REFUSED_DISTINCT = "AnalysisException:DISTINCT_WINDOW_FUNCTION_UNSUPPORTED"
EMPTY_LIST = (
    "RG0's O7 and O8: SQL array_agg answers NULL over a frame that holds no row and keeps a NULL "
    "element, where Spark answers [] and drops it"
)
CALENDAR_DAY = (
    "a DAY bound over a TIMESTAMP key is 24 hours on RePark and a calendar day in the session "
    "zone on Spark, so frames differ across New York's DST change, also for frames that hold "
    "the current row"
)
DECIMAL_ERROR = (
    "with ANSI on, a DECIMAL sum or avg that overflows in a window raises PySparkException "
    "carrying NUMERIC_VALUE_OUT_OF_RANGE where Spark raises ArithmeticException carrying "
    "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION, on the base as well"
)
NATIVE_REFUSED: dict[str, str] = {
    f"native/sum_distinct.int/{frame}/{order}": (
        "UnsupportedOperationException:This feature is not implemented: sum(DISTINCT ...) OVER "
        f"(... {FRAMES[frame][0]}) is refused"
    )
    for frame in FRAMES
    for order in ORDERS
}
DEPARTS: dict[str, str] = {
    **{
        f"sql/array_agg/{frame}/{order}": EMPTY_LIST
        for frame in ("before", "after")
        for order in ("asc", "desc")
    },
    "zone/America/New_York/ts-days-before": CALENDAR_DAY,
    "zone/America/New_York/ts-days-refill": CALENDAR_DAY,
}
DEPARTS_WITH_ANSI: dict[str, str] = dict.fromkeys(
    ("sql/overflow/decimal-sum", "sql/overflow/decimal-avg", "write/overflow-decimal"),
    DECIMAL_ERROR,
)
FLIPPED = {"before": "after", "after": "before"}
DOORS = ("spark", "native")


def _marks(key: str, mode: str = "") -> Any:
    reason = DEPARTS.get(key) or (DEPARTS_WITH_ANSI.get(key) if mode == "true" else None)
    return pytest.mark.xfail(strict=True, reason=reason) if reason else ()


def _reference(key: str) -> str:
    door, _, rest = key.partition("/")
    if door != "native":
        return key
    fid, _, tail = rest.partition("/")
    return f"sql/{DISTINCT_TWINS.get(fid, fid)}/{tail}"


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


def _physical(rows: list[tuple[str, str]]) -> str:
    return dict(rows)["physical_plan"]


CASES = [
    pytest.param(mode, key, id=f"{mode}-{key}", marks=_marks(key, mode))
    for mode in ANSI_MODES
    for key in KEYS
]
NATIVE_CASES = [pytest.param(key, id=key, marks=_marks(key)) for key in NATIVE_KEYS]
PLAN_CASES = [pytest.param(door, name, id=f"{door}-{name}") for door in DOORS for name in REVERSED]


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
    root = tmp_path_factory.mktemp("spark-range-frame-gap-1-native")
    native = PyReparkSession.native()
    for name, table in TABLES.items():
        path = root / f"{name}.parquet"
        pq.write_table(table(), path)
        native.create_or_replace_temp_view(name, native.read_parquet(str(path)))
    answers: dict[str, Any] = {}
    for cell in native_cells():
        try:
            table = pa.table(native.sql(cell["sql"]))
        except Exception as error:
            answers[cell["key"]] = {"error": outcome(error)}
            continue
        answers[cell["key"]] = rendered([list(row.values()) for row in table.to_pylist()])
    return answers


@pytest.fixture(scope="module")
def plans(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, str]]:
    path = tmp_path_factory.mktemp("spark-range-frame-gap-1-plans") / "pin.parquet"
    pq.write_table(TABLES["pin"](), path)
    _reset_active_session_for_tests()
    session = ReparkSession.builder.appName("test-spark-range-frame-gap-1-plans").getOrCreate()
    session.read.parquet(str(path)).createOrReplaceTempView("pin")
    spark = {
        name: _physical(
            [(row[0], row[1]) for row in session.sql(f"EXPLAIN {reversed_sql(name)}").collect()]
        )
        for name in REVERSED
    }
    session.stop()
    _reset_active_session_for_tests()
    native = PyReparkSession.native()
    native.create_or_replace_temp_view("pin", native.read_parquet(str(path)))
    native_plans = {
        name: _physical(
            [
                (row["plan_type"], row["plan"])
                for row in pa.table(native.sql(f"EXPLAIN {reversed_sql(name)}")).to_pylist()
            ]
        )
        for name in REVERSED
    }
    return {"spark": spark, "native": native_plans}


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode in ANSI_MODES:
        assert sorted(SPARK[mode]) == KEYS


def test_spark_refuses_each_distinct_window_whose_values_are_distinct_in_every_group() -> None:
    rows = TABLES["pin"]().to_pylist()
    for column in ("i", "x"):
        for group in {row["g"] for row in rows}:
            values = [row[column] for row in rows if row["g"] == group and row[column] is not None]
            assert len(values) == len(set(values)), (column, group)
    twins = [key for key in KEYS if key.startswith("sql/") and key.split("/")[1] in DISTINCT_TWINS]
    assert len(twins) == len(DISTINCT_TWINS) * len(FRAMES) * len(ORDERS)
    for mode in ANSI_MODES:
        for key in twins:
            assert SPARK[mode][key] == {"error": REFUSED_DISTINCT}, (mode, key)


@pytest.mark.parametrize(("mode", "key"), CASES)
def test_a_cell_answers_as_spark(found: dict[str, dict[str, Any]], mode: str, key: str) -> None:
    expected = SPARK[mode][_reference(key)]
    assert _close(found[mode][key], expected), (mode, key, found[mode][key], expected)


@pytest.mark.parametrize("key", NATIVE_CASES)
def test_a_native_door_cell_answers_as_spark(native_found: dict[str, Any], key: str) -> None:
    if key in NATIVE_REFUSED:
        refused = native_found[key]
        assert isinstance(refused, dict), (key, refused)
        assert refused.get("error", "").startswith(NATIVE_REFUSED[key]), (key, refused)
        return
    expected = SPARK["true"][_reference(key)]
    assert _close(native_found[key], expected), (key, native_found[key], expected)


@pytest.mark.parametrize(("door", "name"), PLAN_CASES)
def test_a_window_over_an_input_sorted_the_other_way_is_reversed_without_a_sort_of_its_own(
    plans: dict[str, dict[str, str]], door: str, name: str
) -> None:
    plan = plans[door][name]
    sorts = [line.strip() for line in plan.splitlines() if "SortExec" in line]
    frame = FRAMES[FLIPPED[REVERSED[name][1]]][0]
    assert len(sorts) == 1 and "TopK" in sorts[0] and f"frame: {frame}" in plan, (door, name, plan)
