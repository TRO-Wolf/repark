from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import pytest

import repark
from repark.spark import SparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("gset_empty_1")

ORACLE = json.loads(
    (Path(__file__).parent / "gset_empty_1_spark_oracle.json").read_text(encoding="utf-8")
)
CELLS: dict[str, dict[str, Any]] = ORACLE["cells"]
ANSWERS: dict[str, dict[str, Any]] = ORACLE["answers"]
NATIVE_DOOR: dict[str, Any] = ORACLE["native_door"]


@pytest.fixture(params=["true", "false"])
def ansi_session(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[tuple[str, SparkSession]]:
    ansi = str(request.param)
    warehouse = tmp_path / "warehouse"
    _reset_active_session_for_tests()
    spark = (
        SparkSession.builder.appName("gset_empty_1")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", ansi)
        .getOrCreate()
    )
    for statement in ORACLE["setup"]:
        spark.sql(statement)
    yield ansi, spark
    spark.stop()
    _reset_active_session_for_tests()


def _value(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | float | str):
        return value
    return str(value)


def _rows(collected: Iterable[Any]) -> list[list[Any]]:
    return sorted(([_value(value) for value in row] for row in collected), key=json.dumps)


def _frame(session: SparkSession, spec: dict[str, Any]) -> Any:
    data = session.table(spec["table"])
    if spec["where"]:
        data = data.where(spec["where"])
    grouped = getattr(data, spec["op"])(*spec["keys"])
    if spec["agg"] is None:
        return grouped.count()
    function, column = spec["agg"]
    return grouped.agg(getattr(spark_functions, function)(column))


def _answer(session: SparkSession, cell: dict[str, Any]) -> list[list[Any]]:
    if cell["kind"] == "sql":
        return _rows(session.sql(cell["sql"]).collect())
    if cell["kind"] == "df":
        return _rows(_frame(session, cell).collect())
    if cell["create"]:
        session.sql(cell["create"])
    if "append" in cell:
        _frame(session, cell["append"]).writeTo(cell["target"]).append()
    else:
        session.sql(cell["write"]).collect()
    return _rows(session.sql(cell["read"]).collect())


@pytest.mark.parametrize("name", sorted(CELLS))
def test_a_grouping_set_holding_the_empty_set_answers_as_spark(
    ansi_session: tuple[str, SparkSession], name: str
) -> None:
    ansi, session = ansi_session
    assert _answer(session, CELLS[name]) == ANSWERS[ansi][name]


def test_the_native_door_keeps_the_sql_standard_row() -> None:
    assert NATIVE_DOOR["spark"] == []
    assert _rows(repark.sql(NATIVE_DOOR["sql"]).collect()) == NATIVE_DOOR["kept"]
