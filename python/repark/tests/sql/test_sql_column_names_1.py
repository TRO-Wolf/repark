from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import _sql_column_names_1_cells as cells
import pytest

from repark.spark import SparkSession as ReparkSession
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("test_sql_column_names_1")

_ORACLE = json.loads(
    (Path(__file__).resolve().parent / "sql_column_names_1_spark_oracle.json").read_text(
        encoding="utf-8"
    )
)


@pytest.fixture(scope="module")
def measured(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    scratch = tmp_path_factory.mktemp("sql-column-names-1")
    _reset_active_session_for_tests()
    builder = ReparkSession.builder.appName("sql-column-names-1").config(
        "spark.sql.warehouse.dir", str(scratch / "session")
    )
    for key, value in cells.catalog_settings(scratch / "wh").items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    try:
        return {
            "cells": cells.measure(spark),
            "writes": cells.measure_writes(spark),
            "trips": cells.measure_round_trips(spark),
        }
    finally:
        spark.stop()
        _reset_active_session_for_tests()


def test_the_oracle_holds_every_statement() -> None:
    assert _ORACLE["spark"] == "4.1.2"
    assert sorted(_ORACLE["cells"]) == sorted(cells.STATEMENTS)
    assert sorted(_ORACLE["writes"]) == sorted(cells.WRITES)
    assert sorted(_ORACLE["round_trips"]) == cells.ROUND_TRIPS


@pytest.mark.parametrize("key", sorted(cells.STATEMENTS))
def test_an_unaliased_column_takes_sparks_name_and_metadata(
    measured: dict[str, Any], key: str
) -> None:
    assert measured["cells"][key]["schema"] == _ORACLE["cells"][key]["schema"]


@pytest.mark.parametrize("key", sorted(cells.STATEMENTS))
def test_the_arrow_schema_carries_sparks_names_and_no_metadata(
    measured: dict[str, Any], key: str
) -> None:
    assert measured["cells"][key]["arrow"] == _ORACLE["cells"][key]["arrow"]


@pytest.mark.parametrize("key", sorted(cells.WRITES))
def test_a_written_table_stores_sparks_names(measured: dict[str, Any], key: str) -> None:
    assert measured["writes"][key] == _ORACLE["writes"][key]


@pytest.mark.parametrize("key", cells.ROUND_TRIPS)
def test_a_table_made_from_a_select_takes_it_back_by_name(
    measured: dict[str, Any], key: str
) -> None:
    assert measured["trips"][key] == _ORACLE["round_trips"][key]
