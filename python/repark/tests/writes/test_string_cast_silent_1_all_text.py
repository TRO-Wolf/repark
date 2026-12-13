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
VIEW = "v_case"
CLASS = r"INCOMPATIBLE_DATA_FOR_TABLE\.CANNOT_SAFELY_CAST"
SEEDS = {"DOUBLE": "CAST(0 AS DOUBLE)", "FLOAT": "CAST(0 AS FLOAT)", "STRING": "'0'"}
SEED = [[0, "0.0"]]
ROW_SOURCES = {
    "case": "CASE WHEN id > 2 THEN s ELSE '1.5' END",
    "case_no_else": "CASE id WHEN 2 THEN s END",
    "coalesce": "coalesce(s, '0')",
    "nvl": "nvl(s, s2)",
    "ifnull": "ifnull(s, '')",
    "nvl2": "nvl2(s2, s, '0')",
    "if": "IF(id > 2, s, '')",
    "first_value": "first_value(s) OVER (PARTITION BY id ORDER BY id)",
    "lag": "lag(s) OVER (ORDER BY id)",
    "max_over": "max(s) OVER (PARTITION BY id)",
    "scalar_subquery": f"(SELECT max(s) FROM {SOURCE})",
}
BODY_SOURCES = {
    "max_grouped": f"SELECT id, max(s) AS d FROM {SOURCE} GROUP BY id",
    "min_global": f"SELECT 2 AS id, min(s) AS d FROM {SOURCE}",
}
NESTED = {
    "coalesce_case": f"SELECT id, coalesce(CASE WHEN id > 2 THEN s END, s2) AS d FROM {SOURCE}",
    "nvl_if": f"SELECT id, nvl(IF(id > 2, s, NULL), '') AS d FROM {SOURCE}",
    "max_nvl": f"SELECT id, max(nvl(s, '0')) AS d FROM {SOURCE} GROUP BY id",
    "coalesce_max": f"SELECT id, coalesce(max(s), '0') AS d FROM {SOURCE} GROUP BY id",
    "cte": f"WITH q AS (SELECT id, coalesce(s, '0') AS c FROM {SOURCE}) SELECT id, c AS d FROM q",
    "view": f"SELECT id, c AS d FROM {VIEW}",
    "subquery": (
        f"SELECT id, c AS d FROM "
        f"(SELECT id, CASE WHEN id > 2 THEN s ELSE '0' END AS c FROM {SOURCE}) q"
    ),
    "join": f"SELECT a.id, coalesce(a.s, b.s2) AS d FROM {SOURCE} a JOIN {SOURCE} b ON a.id = b.id",
    "distinct": f"SELECT DISTINCT id, coalesce(s, '0') AS d FROM {SOURCE}",
    "window_case": (
        f"SELECT id, max(CASE WHEN id > 2 THEN s END) OVER (PARTITION BY id) AS d FROM {SOURCE}"
    ),
    "subquery_nvl": f"SELECT id, (SELECT max(nvl(s, '0')) FROM {SOURCE}) AS d FROM {SOURCE}",
    "union_arm": (
        f"SELECT id, coalesce(s, '0') AS d FROM {SOURCE} UNION ALL SELECT id + 10, s2 FROM {SOURCE}"
    ),
}
MIXED = {
    "case_double": "CASE WHEN id > 2 THEN 1.5D ELSE s END",
    "coalesce_double": "coalesce(s, 1.5D)",
    "if_double": "IF(id > 2, 1.5D, s)",
    "nvl2_double": "nvl2(s2, s, 1.5D)",
}
VOID = "CASE WHEN id > 2 THEN NULL END"
STRING_STORED = {
    "case": "1.5",
    "coalesce": "2.5",
    "if": "",
    "first_value": "2.5",
    "scalar_subquery": "2.5",
    "max_grouped": "2.5",
}
SLICE = sorted([*ROW_SOURCES, *BODY_SOURCES])


@pytest.fixture(params=["true", "false"], ids=["ansi_on", "ansi_off"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-string-cast-silent-1-all-text")
        .config("spark.sql.ansi.enabled", request.param)
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    session.sql(f"CREATE TABLE {SOURCE} (id INT, s STRING, s2 STRING) USING iceberg").collect()
    session.sql(f"INSERT INTO {SOURCE} VALUES (2, '2.5', 'x')").collect()
    session.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW {VIEW} AS "
        f"SELECT id, CASE WHEN id > 2 THEN s ELSE '0' END AS c FROM {SOURCE}"
    ).collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def target(spark: Any, dtype: str) -> str:
    name = f"ice.ns.t{next(COUNTER)}"
    spark.sql(f"CREATE TABLE {name} (id INT, d {dtype}) USING iceberg").collect()
    spark.sql(f"INSERT INTO {name} VALUES (0, {SEEDS[dtype]})").collect()
    return name


def rows(spark: Any, name: str) -> list[list[Any]]:
    found = spark.sql(f"SELECT id, CAST(d AS STRING) FROM {name} ORDER BY id").collect()
    return [[row[0], row[1]] for row in found]


def body_of(source: str) -> str:
    if source in BODY_SOURCES:
        return BODY_SOURCES[source]
    if source in NESTED:
        return NESTED[source]
    expr = ROW_SOURCES.get(source) or MIXED.get(source) or VOID
    return f"SELECT id, {expr} AS d FROM {SOURCE}"


def insert_select(spark: Any, name: str, body: str) -> None:
    spark.sql(f"INSERT INTO {name} {body}").collect()


def insert_into(spark: Any, name: str, body: str) -> None:
    spark.sql(body).write.insertInto(name)


def write_to_append(spark: Any, name: str, body: str) -> None:
    spark.sql(body).writeTo(name).append()


def save_as_table_append(spark: Any, name: str, body: str) -> None:
    spark.sql(body).write.mode("append").saveAsTable(name)


DOORS: dict[str, Callable[[Any, str, str], None]] = {
    "insert_select": insert_select,
    "insert_into": insert_into,
    "write_to_append": write_to_append,
    "save_as_table_append": save_as_table_append,
}


@pytest.mark.parametrize("source", SLICE)
@pytest.mark.parametrize("door", sorted(DOORS))
def test_an_all_text_source_into_double_refuses_on_every_append_door(
    spark: Any, door: str, source: str
) -> None:
    name = target(spark, "DOUBLE")
    with pytest.raises(AnalysisException, match=CLASS):
        DOORS[door](spark, name, body_of(source))
    assert rows(spark, name) == SEED


@pytest.mark.parametrize("source", SLICE)
def test_an_all_text_source_into_float_refuses(spark: Any, source: str) -> None:
    name = target(spark, "FLOAT")
    with pytest.raises(AnalysisException, match=CLASS):
        insert_select(spark, name, body_of(source))
    assert rows(spark, name) == SEED


@pytest.mark.parametrize("source", sorted(NESTED))
def test_an_all_text_source_refuses_through_any_nesting(spark: Any, source: str) -> None:
    name = target(spark, "DOUBLE")
    with pytest.raises(AnalysisException, match=CLASS):
        insert_select(spark, name, body_of(source))
    assert rows(spark, name) == SEED


@pytest.mark.parametrize("spark", ["true"], ids=["ansi_on"], indirect=True)
@pytest.mark.parametrize("source", sorted(MIXED))
@pytest.mark.parametrize("door", sorted(DOORS))
def test_a_number_branch_beside_text_widens_and_stores_with_ansi_on(
    spark: Any, door: str, source: str
) -> None:
    name = target(spark, "DOUBLE")
    DOORS[door](spark, name, body_of(source))
    assert rows(spark, name) == [*SEED, [2, "2.5"]]


@pytest.mark.parametrize("door", sorted(DOORS))
def test_an_all_null_case_stores_null(spark: Any, door: str) -> None:
    name = target(spark, "DOUBLE")
    DOORS[door](spark, name, body_of("void"))
    assert rows(spark, name) == [*SEED, [2, None]]


@pytest.mark.parametrize("source", sorted(STRING_STORED))
def test_an_all_text_source_stores_into_a_string_column(spark: Any, source: str) -> None:
    name = target(spark, "STRING")
    insert_select(spark, name, body_of(source))
    assert rows(spark, name) == [[0, "0"], [2, STRING_STORED[source]]]
