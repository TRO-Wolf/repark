from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession
from repark.spark import functions as spark_functions
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("groupby_const_empty_1")

EMPTY_INPUT_SELECTS = [
    "SELECT count(*) FROM ice.g.e GROUP BY 'k'",
    "SELECT count(*) FROM ice.g.e GROUP BY 1 + 1",
    "SELECT DATE'2024-06-15' AS d, count(*) FROM ice.g.e GROUP BY 1",
    "SELECT sum(id), max(d) FROM ice.g.e GROUP BY 'a', 'b'",
    "SELECT count(*) FROM ice.g.e GROUP BY current_date()",
    "SELECT count(*) FROM ice.g.e GROUP BY 'k' HAVING count(*) >= 0",
    "SELECT count(*) FROM ice.g.f WHERE id > 5 GROUP BY 'k'",
]


@pytest.fixture
def session(tmp_path: Path) -> Iterator[SparkSession]:
    warehouse = tmp_path / "warehouse"
    _reset_active_session_for_tests()
    spark = (
        SparkSession.builder.appName("groupby_const_empty_1")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS ice.g")
    spark.sql("CREATE TABLE ice.g.e (id INT, d DATE, s STRING) USING iceberg")
    spark.sql("CREATE TABLE ice.g.f (id INT, d DATE, s STRING) USING iceberg")
    spark.sql("INSERT INTO ice.g.f VALUES (1, DATE'2024-01-01', 'a'), (2, DATE'2024-01-02', 'b')")
    yield spark
    spark.stop()
    _reset_active_session_for_tests()


def rows(frame: Any) -> list[list[Any]]:
    return [list(row) for row in frame.collect()]


@pytest.mark.parametrize("query", EMPTY_INPUT_SELECTS)
def test_constant_only_keys_over_an_empty_input_answer_no_row(
    session: SparkSession, query: str
) -> None:
    assert rows(session.sql(query)) == []


def test_constant_key_over_a_non_empty_input_answers_its_group(session: SparkSession) -> None:
    assert rows(session.sql("SELECT count(*) FROM ice.g.f GROUP BY 'k'")) == [[2]]
    assert rows(session.sql("SELECT count(*) FROM ice.g.e")) == [[0]]
    assert rows(session.sql("SELECT count(*) FROM ice.g.e GROUP BY id, 'k'")) == []


def test_a_scalar_subquery_over_no_group_is_null(session: SparkSession) -> None:
    query = "SELECT id, (SELECT count(*) FROM ice.g.e GROUP BY 'k') AS c FROM ice.g.f ORDER BY id"
    assert rows(session.sql(query)) == [[1, None], [2, None]]


def test_an_insert_of_no_group_stores_nothing(session: SparkSession) -> None:
    session.sql("DROP TABLE IF EXISTS ice.g.t")
    session.sql("CREATE TABLE ice.g.t (n BIGINT) USING iceberg")
    session.sql("INSERT INTO ice.g.t SELECT count(*) FROM ice.g.e GROUP BY 'k'").collect()
    assert rows(session.sql("SELECT * FROM ice.g.t")) == []


def test_a_dataframe_group_by_a_literal_over_no_row_answers_no_row(session: SparkSession) -> None:
    assert rows(session.table("ice.g.e").groupBy(spark_functions.lit("k")).count()) == []
    assert rows(session.table("ice.g.f").groupBy(spark_functions.lit("k")).count()) == [["k", 2]]


def test_a_user_alias_never_collides_with_the_hidden_row_count(session: SparkSession) -> None:
    key = spark_functions.lit("k")
    count_alias = spark_functions.count("*").alias("__repark_group_rows")
    assert rows(session.table("ice.g.e").groupBy(key).agg(count_alias)) == []
    assert rows(session.table("ice.g.f").groupBy(key).agg(count_alias)) == [["k", 2]]
    generated = (
        spark_functions.sum("id").alias("__repark_group_rows_1"),
        spark_functions.max("id").alias("__repark_group_rows_2"),
    )
    assert rows(session.table("ice.g.e").groupBy(key).agg(*generated)) == []
    assert rows(session.table("ice.g.f").groupBy(key).agg(*generated)) == [["k", 3, 2]]


@pytest.mark.parametrize("max_passes", [None, 1])
def test_a_having_that_divides_by_the_count_answers_no_row(
    session: SparkSession, max_passes: int | None
) -> None:
    having = "SELECT 'k', count(*) FROM ice.g.{t} GROUP BY 'k' HAVING 1 / count(*) = {v}"
    if max_passes is not None:
        session.sql(f"SET datafusion.optimizer.max_passes = {max_passes}")
    try:
        assert rows(session.sql(having.format(t="e", v="1"))) == []
        assert rows(session.sql(having.format(t="f", v="0.5"))) == [["k", 2]]
    finally:
        session.sql("SET datafusion.optimizer.max_passes = 3")
