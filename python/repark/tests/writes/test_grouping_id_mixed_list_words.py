from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

WORD_TABLES = (
    "CREATE TABLE u (k INT, v INT) USING iceberg",
    "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
    "CREATE TABLE t2 (k INT, grouping_id INT) USING iceberg",
    "INSERT INTO t2 VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
    "CREATE TABLE t3 (k INT, grouping__id INT) USING iceberg",
    "INSERT INTO t3 VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
    "CREATE TABLE s (k INT, x STRUCT<grouping_id: INT, grouping__id: INT>) USING iceberg",
    "INSERT INTO s VALUES "
    "(1, named_struct('grouping_id', 10, 'grouping__id', 10)), "
    "(1, named_struct('grouping_id', 20, 'grouping__id', 20)), "
    "(NULL, named_struct('grouping_id', 10, 'grouping__id', 10)), "
    "(2, named_struct('grouping_id', 20, 'grouping__id', 20)), "
    "(3, named_struct('grouping_id', CAST(NULL AS INT), 'grouping__id', CAST(NULL AS INT)))",
)


WORDS = {
    "no_call_grouping_id_as_an_implicit_select_alias": (
        "SELECT k, v, count(*) grouping_id FROM u GROUP BY CUBE (k), ROLLUP (v)",
        [
            (1, 10, 1),
            (1, 20, 1),
            (1, None, 2),
            (2, 20, 1),
            (2, None, 1),
            (3, None, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
            (None, None, 1),
            (None, None, 5),
        ],
    ),
    "no_call_grouping_id_as_a_table_alias": (
        (
            "SELECT grouping_id.k, v, count(*) AS y FROM u AS grouping_id GROUP BY ROLLUP "
            "(grouping_id.k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_table_alias_with_columns": (
        "SELECT a, b, count(*) AS y FROM u AS grouping_id (a, b) GROUP BY ROLLUP (a), b",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_cte_name": (
        (
            "WITH grouping_id AS (SELECT k, v FROM u) SELECT k, v, count(*) AS y FROM grouping_id "
            "GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_table_column": (
        "SELECT k, grouping_id, count(*) AS y FROM t2 GROUP BY ROLLUP (k), grouping_id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_struct_field": (
        "SELECT k, x.grouping_id, count(*) AS y FROM s GROUP BY ROLLUP (k), x.grouping_id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping_id_as_a_string_literal": (
        "SELECT k, v, 'grouping_id' AS a, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, "grouping_id", 1),
            (1, 20, "grouping_id", 1),
            (2, 20, "grouping_id", 1),
            (3, None, "grouping_id", 1),
            (None, 10, "grouping_id", 1),
            (None, 10, "grouping_id", 2),
            (None, 20, "grouping_id", 2),
            (None, None, "grouping_id", 1),
        ],
    ),
    "no_call_grouping_id_as_a_comment": (
        (
            "SELECT k, v, count(*) AS y /* grouping_id() */ FROM u GROUP BY ROLLUP (k), v -- "
            "grouping_id"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_select_alias": (
        "SELECT k, v, grouping_id() AS g, count(*) AS grouping_id FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_table_alias": (
        (
            "SELECT grouping_id.k, v, grouping_id() AS g, count(*) AS y FROM u AS grouping_id "
            "GROUP BY ROLLUP (grouping_id.k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_table_alias_with_columns": (
        (
            "SELECT a, b, grouping_id() AS g, count(*) AS y FROM u AS grouping_id (a, b) GROUP BY "
            "ROLLUP (a), b"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_cte_name": (
        (
            "WITH grouping_id AS (SELECT k, v FROM u) SELECT k, v, grouping_id() AS g, count(*) "
            "AS y FROM grouping_id GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_table_column": (
        (
            "SELECT k, grouping_id, grouping_id() AS g, count(*) AS y FROM t2 GROUP BY ROLLUP "
            "(k), grouping_id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_struct_field": (
        (
            "SELECT k, x.grouping_id, grouping_id() AS g, count(*) AS y FROM s GROUP BY ROLLUP "
            "(k), x.grouping_id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_string_literal": (
        (
            "SELECT k, v, 'grouping_id' AS a, grouping_id() AS g, count(*) AS y FROM u GROUP BY "
            "ROLLUP (k), v"
        ),
        [
            (1, 10, "grouping_id", 0, 1),
            (1, 20, "grouping_id", 0, 1),
            (2, 20, "grouping_id", 0, 1),
            (3, None, "grouping_id", 0, 1),
            (None, 10, "grouping_id", 0, 1),
            (None, 10, "grouping_id", 2, 2),
            (None, 20, "grouping_id", 2, 2),
            (None, None, "grouping_id", 2, 1),
        ],
    ),
    "a_call_beside_grouping_id_as_a_comment": (
        (
            "SELECT k, v, grouping_id() AS g, count(*) AS y /* grouping_id() */ FROM u GROUP BY "
            "ROLLUP (k), v -- grouping_id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "no_call_grouping__id_as_an_implicit_select_alias": (
        "SELECT k, v, count(*) grouping__id FROM u GROUP BY CUBE (k), ROLLUP (v)",
        [
            (1, 10, 1),
            (1, 20, 1),
            (1, None, 2),
            (2, 20, 1),
            (2, None, 1),
            (3, None, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
            (None, None, 1),
            (None, None, 5),
        ],
    ),
    "no_call_grouping__id_as_a_table_alias": (
        (
            "SELECT grouping__id.k, v, count(*) AS y FROM u AS grouping__id GROUP BY ROLLUP "
            "(grouping__id.k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_table_alias_with_columns": (
        "SELECT a, b, count(*) AS y FROM u AS grouping__id (a, b) GROUP BY ROLLUP (a), b",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_cte_name": (
        (
            "WITH grouping__id AS (SELECT k, v FROM u) SELECT k, v, count(*) AS y FROM "
            "grouping__id GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_table_column": (
        "SELECT k, grouping__id, count(*) AS y FROM t3 GROUP BY ROLLUP (k), grouping__id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_struct_field": (
        "SELECT k, x.grouping__id, count(*) AS y FROM s GROUP BY ROLLUP (k), x.grouping__id",
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "no_call_grouping__id_as_a_string_literal": (
        "SELECT k, v, 'grouping__id' AS a, count(*) AS y FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, "grouping__id", 1),
            (1, 20, "grouping__id", 1),
            (2, 20, "grouping__id", 1),
            (3, None, "grouping__id", 1),
            (None, 10, "grouping__id", 1),
            (None, 10, "grouping__id", 2),
            (None, 20, "grouping__id", 2),
            (None, None, "grouping__id", 1),
        ],
    ),
    "no_call_grouping__id_as_a_comment": (
        (
            "SELECT k, v, count(*) AS y /* grouping__id() */ FROM u GROUP BY ROLLUP (k), v -- "
            "grouping__id"
        ),
        [
            (1, 10, 1),
            (1, 20, 1),
            (2, 20, 1),
            (3, None, 1),
            (None, 10, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_select_alias": (
        "SELECT k, v, grouping_id() AS g, count(*) AS grouping__id FROM u GROUP BY ROLLUP (k), v",
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_table_alias": (
        (
            "SELECT grouping__id.k, v, grouping_id() AS g, count(*) AS y FROM u AS grouping__id "
            "GROUP BY ROLLUP (grouping__id.k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_table_alias_with_columns": (
        (
            "SELECT a, b, grouping_id() AS g, count(*) AS y FROM u AS grouping__id (a, b) GROUP "
            "BY ROLLUP (a), b"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_cte_name": (
        (
            "WITH grouping__id AS (SELECT k, v FROM u) SELECT k, v, grouping_id() AS g, count(*) "
            "AS y FROM grouping__id GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_table_column": (
        (
            "SELECT k, grouping__id, grouping_id() AS g, count(*) AS y FROM t3 GROUP BY ROLLUP "
            "(k), grouping__id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_struct_field": (
        (
            "SELECT k, x.grouping__id, grouping_id() AS g, count(*) AS y FROM s GROUP BY ROLLUP "
            "(k), x.grouping__id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_string_literal": (
        (
            "SELECT k, v, 'grouping__id' AS a, grouping_id() AS g, count(*) AS y FROM u GROUP BY "
            "ROLLUP (k), v"
        ),
        [
            (1, 10, "grouping__id", 0, 1),
            (1, 20, "grouping__id", 0, 1),
            (2, 20, "grouping__id", 0, 1),
            (3, None, "grouping__id", 0, 1),
            (None, 10, "grouping__id", 0, 1),
            (None, 10, "grouping__id", 2, 2),
            (None, 20, "grouping__id", 2, 2),
            (None, None, "grouping__id", 2, 1),
        ],
    ),
    "a_call_beside_grouping__id_as_a_comment": (
        (
            "SELECT k, v, grouping_id() AS g, count(*) AS y /* grouping__id() */ FROM u GROUP BY "
            "ROLLUP (k), v -- grouping__id"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("grouping-id-mixed-list")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.ns").collect()
    spark.sql("USE hc.ns").collect()
    yield spark
    spark.stop()


def seed_words(spark: Any) -> None:
    for statement in WORD_TABLES:
        spark.sql(statement).collect()


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=repr)


@pytest.mark.parametrize("key", sorted(WORDS))
def test_a_word_spelled_grouping_id_answers_as_spark_with_or_without_a_call(
    session: Any, key: str
) -> None:
    sql, spark_rows = WORDS[key]
    seed_words(session)
    assert ordered(session.sql(sql).collect()) == spark_rows
