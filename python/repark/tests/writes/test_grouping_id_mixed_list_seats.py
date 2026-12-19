from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

MODES = ["copy-on-write", "merge-on-read"]
REFUSED = "is refused: RePark plans only one WITH ROLLUP"
UNORDERED = "where no order of its grouping sets numbers grouping_id by the keys as written"
S2 = "SELECT k, v, grouping_id() AS x, count(*) AS y FROM u GROUP BY "

READS = {
    "having": (
        ("SELECT k, v, count(*) AS y FROM u GROUP BY ROLLUP (k), v HAVING grouping_id() = 2"),
        [(None, 10, 2), (None, 20, 2), (None, None, 1)],
    ),
    "having_beside_select": (
        (S2 + "CUBE (v), k HAVING grouping_id() > 0"),
        [(1, None, 2, 2), (2, None, 2, 1), (3, None, 2, 1), (None, None, 2, 1)],
    ),
    "order_by_limit": (
        (
            "SELECT k, v, count(*) AS y FROM u GROUP BY ROLLUP (k), v "
            "ORDER BY grouping_id() DESC, k NULLS FIRST, v NULLS FIRST "
            "LIMIT 3"
        ),
        [(None, 10, 2), (None, 20, 2), (None, None, 1)],
    ),
    "beside_grouping": (
        (
            "SELECT k, v, grouping(k) AS a, grouping(v) AS b, "
            "grouping_id() AS x, count(*) AS y FROM u GROUP BY ROLLUP "
            "(k), v"
        ),
        [
            (1, 10, 0, 0, 0, 1),
            (1, 20, 0, 0, 0, 1),
            (2, 20, 0, 0, 0, 1),
            (3, None, 0, 0, 0, 1),
            (None, 10, 0, 0, 0, 1),
            (None, 10, 1, 0, 2, 2),
            (None, 20, 1, 0, 2, 2),
            (None, None, 1, 0, 2, 1),
        ],
    ),
    "named_keys": (
        ("SELECT k, v, grouping_id(k, v) AS x, count(*) AS y FROM u GROUP BY ROLLUP (k), v"),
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
    "named_keys_cube": (
        ("SELECT k, v, grouping_id(k, v) AS x, count(*) AS y FROM u GROUP BY CUBE (k), ROLLUP (v)"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "arithmetic": (
        ("SELECT k, v, grouping_id() * 10 + 1 AS x, count(*) AS y FROM u GROUP BY CUBE (v), k"),
        [
            (1, 10, 1, 1),
            (1, 20, 1, 1),
            (1, None, 21, 2),
            (2, 20, 1, 1),
            (2, None, 21, 1),
            (3, None, 1, 1),
            (3, None, 21, 1),
            (None, 10, 1, 1),
            (None, None, 21, 1),
        ],
    ),
    "cte": (
        (
            "WITH q AS (SELECT k, v, grouping_id() AS x, count(*) AS y "
            "FROM u GROUP BY ROLLUP (k), v) SELECT * FROM q"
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
    "derived": (
        (
            "SELECT * FROM (SELECT k, v, grouping_id() AS x, count(*) AS "
            "y FROM u GROUP BY ROLLUP (k), v) q"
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
    "outer_block_without_grouping_id": (
        (
            "SELECT x, sum(y) AS y FROM (SELECT k, v, grouping_id() AS x, "
            "count(*) AS y FROM u GROUP BY ROLLUP (k), v) q GROUP BY x"
        ),
        [(0, 5), (2, 5)],
    ),
    "inner_block_without_grouping_id": (
        (
            "SELECT k, v, grouping_id() AS x, count(*) AS y FROM (SELECT "
            "k, v, count(*) AS c FROM u GROUP BY CUBE (k), ROLLUP (k), v) "
            "q GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 0, 3),
            (1, 20, 0, 3),
            (2, 20, 0, 3),
            (3, None, 0, 3),
            (None, 10, 0, 4),
            (None, 10, 2, 7),
            (None, 20, 0, 1),
            (None, 20, 2, 7),
            (None, None, 0, 1),
            (None, None, 2, 4),
        ],
    ),
    "union": (
        (
            S2 + "ROLLUP (k), v UNION ALL SELECT k, v, grouping_id() AS x, "
            "count(*) AS y FROM u GROUP BY CUBE (v), k"
        ),
        [
            (1, 10, 0, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 2),
            (2, 20, 0, 1),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
            (None, None, 2, 1),
        ],
    ),
    "hive_spelling_in_cte": (
        (
            "WITH q AS (SELECT k, v, grouping_id() AS b FROM u GROUP BY "
            "k, v GROUPING SETS ((v), (k, v))) SELECT k, v, grouping_id() "
            "AS x, count(*) AS y FROM q GROUP BY ROLLUP (k), v"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 2),
            (None, 10, 2, 3),
            (None, 20, 0, 1),
            (None, 20, 2, 3),
            (None, None, 0, 1),
            (None, None, 2, 2),
        ],
    ),
    "with_rollup_in_cte": (
        (
            "WITH q AS (SELECT k, v, count(*) AS b FROM u GROUP BY k, v "
            "WITH ROLLUP) SELECT k, v, grouping_id() AS x, count(*) AS y "
            "FROM q GROUP BY CUBE (v), k"
        ),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 0, 1),
            (1, None, 2, 3),
            (2, 20, 0, 1),
            (2, None, 0, 1),
            (2, None, 2, 2),
            (3, None, 0, 2),
            (3, None, 2, 2),
            (None, 10, 0, 1),
            (None, None, 0, 2),
            (None, None, 2, 3),
        ],
    ),
    "hive_spelling": (
        (S2 + "k, v GROUPING SETS ((v), (k, v))"),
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
    "with_rollup": (
        (S2 + "k, v WITH ROLLUP"),
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, None, 1, 1),
            (None, None, 3, 5),
        ],
    ),
    "repeated_sets_without_grouping_id": (
        ("SELECT k, count(*) AS y FROM u GROUP BY CUBE (k), ROLLUP (k)"),
        [
            (1, 2),
            (1, 2),
            (1, 2),
            (2, 1),
            (2, 1),
            (2, 1),
            (3, 1),
            (3, 1),
            (3, 1),
            (None, 1),
            (None, 1),
            (None, 1),
            (None, 5),
        ],
    ),
    "ansi_off": (
        (S2 + "ROLLUP (k), v"),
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

WRITES = {
    "insert": (
        (
            "INSERT INTO tgt SELECT k, v, grouping_id() AS x, count(*) AS "
            "y FROM u GROUP BY ROLLUP (k), v"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 2, 2, 2),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "insert_overwrite": (
        (
            "INSERT OVERWRITE tgt SELECT k, v, grouping_id() AS x, "
            "count(*) AS y FROM u GROUP BY ROLLUP (k), v"
        ),
        "tgt",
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
    "create_table_as_select": (
        (
            "CREATE TABLE src USING iceberg TBLPROPERTIES "
            "('format-version'='2', 'write.delete.mode'='copy-on-write', "
            "'write.update.mode'='copy-on-write', "
            "'write.merge.mode'='copy-on-write') AS SELECT k, v, "
            "grouping_id() AS x, count(*) AS y FROM u GROUP BY ROLLUP "
            "(k), v"
        ),
        "src",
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
    "merge": (
        (
            "MERGE INTO tgt USING (SELECT k, v, grouping_id() AS x, "
            "count(*) AS y FROM u GROUP BY ROLLUP (k), v) s ON tgt.y = "
            "s.y + 1000 WHEN NOT MATCHED THEN INSERT *"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (2, 2, 2, 2),
            (2, 20, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 2, 1),
        ],
    ),
    "three_items": (
        (
            "INSERT INTO tgt SELECT k, v, grouping_id() AS x, count(*) AS "
            "y FROM t3 GROUP BY CUBE (k), ROLLUP (v), b"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 1),
            (1, None, 2, 1),
            (2, 2, 2, 2),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, 10, 4, 2),
            (None, 20, 4, 1),
            (None, 20, 4, 1),
            (None, None, 2, 1),
            (None, None, 4, 1),
            (None, None, 6, 1),
            (None, None, 6, 1),
            (None, None, 6, 1),
            (None, None, 6, 2),
        ],
    ),
    "repeated_sets": (
        (
            "INSERT INTO tgt SELECT k, k, grouping_id() AS x, count(*) AS "
            "y FROM u GROUP BY CUBE (k), ROLLUP (k)"
        ),
        "tgt",
        [
            (1, 1, 0, 2),
            (1, 1, 0, 2),
            (1, 1, 0, 2),
            (1, 1, 1, 1),
            (2, 2, 0, 1),
            (2, 2, 0, 1),
            (2, 2, 0, 1),
            (2, 2, 2, 2),
            (3, 3, 0, 1),
            (3, 3, 0, 1),
            (3, 3, 0, 1),
            (None, None, 0, 1),
            (None, None, 0, 1),
            (None, None, 0, 1),
            (None, None, 1, 5),
        ],
    ),
    "insert_beside_a_table_alias_spelled_grouping_id": (
        (
            "INSERT INTO tgt SELECT grouping_id.k, v, count(*) AS x, 0 AS y FROM u AS grouping_id "
            "GROUP BY CUBE (grouping_id.k), ROLLUP (v)"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 1, 0),
            (1, 20, 1, 0),
            (1, None, 2, 0),
            (2, 2, 2, 2),
            (2, 20, 1, 0),
            (2, None, 1, 0),
            (3, None, 1, 0),
            (3, None, 1, 0),
            (None, 10, 1, 0),
            (None, 10, 2, 0),
            (None, 20, 2, 0),
            (None, None, 1, 0),
            (None, None, 1, 0),
            (None, None, 5, 0),
        ],
    ),
    "insert_calling_beside_a_table_alias_spelled_grouping_id": (
        (
            "INSERT INTO tgt SELECT grouping_id.k, v, grouping_id() AS x, count(*) AS y FROM u AS "
            "grouping_id GROUP BY CUBE (grouping_id.k), ROLLUP (v)"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 2, 2, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "insert_beside_a_table_alias_spelled_grouping__id": (
        (
            "INSERT INTO tgt SELECT grouping__id.k, v, count(*) AS x, 0 AS y FROM u AS "
            "grouping__id GROUP BY CUBE (grouping__id.k), ROLLUP (v)"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 1, 0),
            (1, 20, 1, 0),
            (1, None, 2, 0),
            (2, 2, 2, 2),
            (2, 20, 1, 0),
            (2, None, 1, 0),
            (3, None, 1, 0),
            (3, None, 1, 0),
            (None, 10, 1, 0),
            (None, 10, 2, 0),
            (None, 20, 2, 0),
            (None, None, 1, 0),
            (None, None, 1, 0),
            (None, None, 5, 0),
        ],
    ),
    "insert_calling_beside_a_table_alias_spelled_grouping__id": (
        (
            "INSERT INTO tgt SELECT grouping__id.k, v, grouping_id() AS x, count(*) AS y FROM u "
            "AS grouping__id GROUP BY CUBE (grouping__id.k), ROLLUP (v)"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 2, 2, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (3, None, 0, 1),
            (3, None, 1, 1),
            (None, 10, 0, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "insert_with_a_select_alias_spelled_grouping_id": (
        (
            "INSERT INTO tgt SELECT k, v, 0 AS grouping_id, count(*) AS y FROM u GROUP BY CUBE "
            "(k), ROLLUP (v)"
        ),
        "tgt",
        [
            (1, 1, 1, 1),
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 0, 2),
            (2, 2, 2, 2),
            (2, 20, 0, 1),
            (2, None, 0, 1),
            (3, None, 0, 1),
            (3, None, 0, 1),
            (None, 10, 0, 1),
            (None, 10, 0, 2),
            (None, 20, 0, 2),
            (None, None, 0, 1),
            (None, None, 0, 1),
            (None, None, 0, 5),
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


def seed(spark: Any, mode: str = "copy-on-write") -> None:
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        "CREATE TABLE u (k INT, v INT) USING iceberg",
        "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
        "CREATE TABLE t3 (k INT, v INT, b INT) USING iceberg",
        "INSERT INTO t3 VALUES (1, 10, 100), (1, 20, NULL), (NULL, 10, 100), (2, 20, 200), "
        "(3, NULL, 300)",
        "CREATE TABLE t (k INT, v INT, b INT, x INT) USING iceberg",
        "INSERT INTO t VALUES (1, 10, 100, 7), (1, 20, NULL, 7), (NULL, 10, 100, 8), "
        "(2, 20, 200, NULL), (3, NULL, 300, 8)",
        f"CREATE TABLE tgt (k INT, v INT, x BIGINT, y BIGINT) USING iceberg{props}",
        "INSERT INTO tgt VALUES (1, 1, 1, 1), (2, 2, 2, 2)",
    ):
        spark.sql(statement).collect()


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=repr)


def stored(spark: Any, name: str) -> list[tuple[Any, ...]]:
    return ordered(spark.sql(f"SELECT * FROM hc.ns.{name}").collect())


def metadata_state(warehouse: Path, name: str) -> tuple[str, Any]:
    folder = warehouse / "ns" / name / "metadata"
    location = folder / f"v{(folder / 'version-hint.text').read_text().strip()}.metadata.json"
    return location.name, json.loads(location.read_text()).get("current-snapshot-id")


@pytest.mark.parametrize("key", sorted(READS))
def test_grouping_id_in_each_clause_and_block_numbers_its_keys_as_written(
    session: Any, key: str
) -> None:
    sql, spark_rows = READS[key]
    seed(session)
    session.conf.set("spark.sql.ansi.enabled", "false" if key == "ansi_off" else "true")
    assert ordered(session.sql(sql).collect()) == spark_rows


def test_a_temporary_view_body_numbers_its_keys_as_written(session: Any) -> None:
    seed(session)
    session.sql(f"CREATE OR REPLACE TEMPORARY VIEW w AS {S2}ROLLUP (k), v").collect()
    assert ordered(session.sql("SELECT * FROM w").collect()) == READS["cte"][1]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(WRITES))
def test_every_write_kind_stores_sparks_rows(session: Any, key: str, mode: str) -> None:
    sql, target, spark_rows = WRITES[key]
    seed(session, mode)
    props = "'copy-on-write'" if mode == "copy-on-write" else "'merge-on-read'"
    session.sql(sql.replace("'copy-on-write'", props)).collect()
    assert stored(session, target) == spark_rows


@pytest.mark.parametrize("mode", MODES)
def test_the_writer_append_stores_sparks_rows(session: Any, mode: str) -> None:
    seed(session, mode)
    session.sql(f"{S2}ROLLUP (k), v").writeTo("hc.ns.tgt").append()
    assert stored(session, "tgt") == WRITES["insert"][2]


@pytest.mark.parametrize("mode", MODES)
def test_a_refused_write_changes_nothing(session: Any, warehouse: Path, mode: str) -> None:
    seed(session, mode)
    rows_before = stored(session, "tgt")
    state_before = metadata_state(warehouse, "tgt")
    assert state_before[1] is not None
    statement = (
        "INSERT INTO tgt SELECT k, v, grouping_id() AS x, count(*) AS y FROM t3 "
        "GROUP BY GROUPING SETS ((k), (v)), b"
    )
    with pytest.raises(Exception, match=UNORDERED):
        session.sql(statement).collect()
    with pytest.raises(Exception, match=UNORDERED):
        session.sql(statement.removeprefix("INSERT INTO tgt ")).writeTo("hc.ns.tgt").append()
    assert stored(session, "tgt") == rows_before
    assert metadata_state(warehouse, "tgt") == state_before
    with pytest.raises(Exception, match=UNORDERED):
        session.sql(
            "CREATE TABLE src USING iceberg AS " + statement.removeprefix("INSERT INTO tgt ")
        ).collect()
    names = {row[1] for row in session.sql("SHOW TABLES IN hc.ns").collect()}
    assert "src" not in names
