from __future__ import annotations

import itertools
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.errors import AnalysisException
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
SOURCE = "ice.ns.src"
CLASS = r"INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST"
SEED = [[0, "0.0"]]
STORED = [[0, "0.0"], [2, "2.5"]]
SOURCES = {"column": "s", "expression": "concat(s, '')"}
TYPES = ["FLOAT", "DOUBLE"]


@pytest.fixture(params=["true", "false"], ids=["ansi_on", "ansi_off"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-string-cast-silent-1-store")
        .config("spark.sql.ansi.enabled", request.param)
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    session.sql(f"CREATE TABLE {SOURCE} (id INT, s STRING) USING iceberg").collect()
    session.sql(f"INSERT INTO {SOURCE} VALUES (2, '2.5')").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def target(spark: Any, dtype: str) -> str:
    name = f"ice.ns.t{next(COUNTER)}"
    spark.sql(f"CREATE TABLE {name} (id INT, d {dtype}) USING iceberg").collect()
    spark.sql(f"INSERT INTO {name} VALUES (0, CAST(0 AS {dtype}))").collect()
    return name


def rows(spark: Any, name: str) -> list[list[Any]]:
    found = spark.sql(f"SELECT id, CAST(d AS STRING) FROM {name} ORDER BY id").collect()
    return [[row[0], row[1]] for row in found]


def frame(spark: Any, source: str) -> Any:
    return spark.sql(f"SELECT id, {source} AS d FROM {SOURCE}")


def insert_select(spark: Any, name: str, source: str) -> None:
    spark.sql(f"INSERT INTO {name} SELECT id, {source} FROM {SOURCE}").collect()


def insert_into(spark: Any, name: str, source: str) -> None:
    frame(spark, source).write.insertInto(name)


def write_to_append(spark: Any, name: str, source: str) -> None:
    frame(spark, source).writeTo(name).append()


def save_as_table_append(spark: Any, name: str, source: str) -> None:
    frame(spark, source).write.mode("append").saveAsTable(name)


DOORS: dict[str, Callable[[Any, str, str], None]] = {
    "insert_select": insert_select,
    "insert_into": insert_into,
    "write_to_append": write_to_append,
    "save_as_table_append": save_as_table_append,
}


@pytest.mark.parametrize("dtype", TYPES)
@pytest.mark.parametrize("source", sorted(SOURCES))
@pytest.mark.parametrize("door", sorted(DOORS))
def test_a_text_source_into_a_float_column_refuses_on_every_append_door(
    spark: Any, door: str, source: str, dtype: str
) -> None:
    name = target(spark, dtype)
    with pytest.raises(AnalysisException, match=CLASS):
        DOORS[door](spark, name, SOURCES[source])
    assert rows(spark, name) == SEED


@pytest.mark.parametrize("dtype", TYPES)
def test_a_text_literal_into_a_float_column_refuses(spark: Any, dtype: str) -> None:
    name = target(spark, dtype)
    with pytest.raises(AnalysisException, match=CLASS):
        spark.sql(f"INSERT INTO {name} SELECT 2 AS id, '2.5' AS d").collect()
    assert rows(spark, name) == SEED


@pytest.mark.parametrize("cast", TYPES)
@pytest.mark.parametrize("dtype", TYPES)
@pytest.mark.parametrize("door", sorted(DOORS))
def test_an_explicit_cast_of_the_text_still_stores(
    spark: Any, door: str, dtype: str, cast: str
) -> None:
    name = target(spark, dtype)
    DOORS[door](spark, name, f"CAST(s AS {cast})")
    assert rows(spark, name) == STORED


@pytest.mark.parametrize("dtype", TYPES)
def test_insert_overwrite_of_a_text_source_keeps_refusing(spark: Any, dtype: str) -> None:
    name = target(spark, dtype)
    with pytest.raises(AnalysisException, match=CLASS):
        spark.sql(f"INSERT OVERWRITE {name} SELECT id, s FROM {SOURCE}").collect()
    assert rows(spark, name) == SEED
