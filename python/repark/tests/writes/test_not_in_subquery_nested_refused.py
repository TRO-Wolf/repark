from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

CARD = "NOT-IN-SUBQUERY-DISJUNCT-1"
DELETE_REFUSAL = "DELETE with a subquery in its WHERE clause is refused"
UPDATE_REFUSAL = "UPDATE with a subquery in its WHERE clause is refused"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]

REFUSED_READS = {
    "under_or": "SELECT id FROM t WHERE k NOT IN (SELECT x FROM u) OR v > 100",
    "null_in_the_set_under_or": "SELECT id FROM t WHERE k NOT IN (SELECT x FROM s) OR v > 100",
    "in_case": (
        "SELECT id FROM t WHERE CASE WHEN k NOT IN (SELECT x FROM s) THEN true ELSE false END"
    ),
    "not_of_in_under_or": (
        "SELECT id FROM hc.ns.t WHERE NOT (k IN (SELECT x FROM hc.ns.s)) OR v > 100"
    ),
    "and_under_or": "SELECT id FROM t WHERE k NOT IN (SELECT x FROM s) AND v > 0 OR id = 99",
    "correlated_under_or": (
        "SELECT id FROM t WHERE k NOT IN (SELECT x FROM s WHERE s.x <= t.v) OR v > 100"
    ),
    "having_under_or": (
        "SELECT k FROM t GROUP BY k HAVING k NOT IN (SELECT x FROM u) OR count(*) > 5"
    ),
    "select_list": "SELECT id, k NOT IN (SELECT x FROM u) AS m FROM t",
    "aggregate_argument": ("SELECT count_if(k NOT IN (SELECT x FROM hc.ns.u)) AS c FROM hc.ns.t"),
    "left_join_condition": (
        "SELECT t.id, t2.id AS j FROM t LEFT JOIN t2 ON t.id = t2.id "
        "AND t.k NOT IN (SELECT x FROM u)"
    ),
    "inner_join_condition_under_or": (
        "SELECT t.id FROM hc.ns.t AS t JOIN hc.ns.t2 AS t2 ON t.id = t2.id "
        "AND (t.k NOT IN (SELECT x FROM hc.ns.u) OR t.v > 100)"
    ),
    "nullable_key": "SELECT id FROM t WHERE k NOT IN (SELECT x FROM src) OR v > 100",
    "nullable_subquery_column": "SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM u) OR v > 100",
    "cast_key": "SELECT id FROM tgt WHERE CAST(k AS BIGINT) NOT IN (SELECT x FROM src) OR v > 100",
    "key_below_an_outer_join": (
        "SELECT tgt.id FROM tgt LEFT JOIN src ON tgt.k = src.x "
        "WHERE src.x NOT IN (SELECT x FROM src) OR tgt.v > 100"
    ),
}
SPARK_READS = {
    "not_null_under_or": ("SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM src) OR v > 100", [4]),
    "not_null_in_case": (
        "SELECT id FROM tgt WHERE CASE WHEN k NOT IN (SELECT x FROM src) THEN true ELSE false END",
        [4],
    ),
    "positive_in_under_or": ("SELECT id FROM t WHERE k IN (SELECT x FROM u) OR v > 35", [1, 2, 4]),
    "positive_in_in_case": (
        "SELECT id FROM t WHERE CASE WHEN k IN (SELECT x FROM u) THEN false ELSE true END",
        [3, 4],
    ),
    "top_level_conjunct": ("SELECT id FROM t WHERE k NOT IN (SELECT x FROM s)", []),
    "under_another_not_at_the_top": (
        "SELECT id FROM hc.ns.t WHERE NOT (k NOT IN (SELECT x FROM hc.ns.u))",
        [1, 2],
    ),
    "inner_join_condition": (
        "SELECT t.id FROM t JOIN t2 ON t.id = t2.id AND t.k NOT IN (SELECT x FROM u)",
        [4],
    ),
    "inner_join_condition_null_in_the_set": (
        "SELECT t.id FROM t JOIN t2 ON t.id = t2.id AND t.k NOT IN (SELECT x FROM s)",
        [],
    ),
}
REFUSED_WRITES = {
    "insert_case": (
        "INSERT INTO t2 SELECT id FROM t WHERE CASE WHEN k NOT IN (SELECT x FROM u) "
        "THEN true ELSE false END",
        "t2",
        CARD,
    ),
    "insert_overwrite_or": (
        "INSERT OVERWRITE t2 SELECT id FROM t WHERE k NOT IN (SELECT x FROM u) OR v > 100",
        "t2",
        CARD,
    ),
    "merge_source_or": (
        "MERGE INTO t2 USING (SELECT id FROM t WHERE k NOT IN (SELECT x FROM u) OR v > 100) AS src "
        "ON t2.id = src.id WHEN MATCHED THEN DELETE",
        "t2",
        CARD,
    ),
    "delete_or": ("DELETE FROM t WHERE k NOT IN (SELECT x FROM u) OR v > 100", "t", DELETE_REFUSAL),
    "update_or": (
        "UPDATE t SET v = 0 WHERE k NOT IN (SELECT x FROM u) OR v > 100",
        "t",
        UPDATE_REFUSAL,
    ),
}
SPARK_WRITES = {
    "insert_not_null": (
        "INSERT INTO t2 SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM src) OR v > 100",
        "t2",
        [1, 2, 3, 4, 4],
    ),
    "ctas_not_null": (
        "CREATE TABLE t3 USING iceberg AS SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM src) "
        "OR v > 100",
        "t3",
        [4],
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("not-in-subquery-nested")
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


def seed(spark: Any, mode: str) -> None:
    modes = (
        "TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        f"CREATE TABLE t (id INT, k INT, v INT) USING iceberg {modes}",
        "INSERT INTO t VALUES (1, 1, 10), (2, 2, 20), (3, NULL, 30), (4, 4, 40)",
        "CREATE TABLE s (x INT) USING iceberg",
        "INSERT INTO s VALUES (1), (NULL)",
        "CREATE TABLE u (x INT) USING iceberg",
        "INSERT INTO u VALUES (1), (2)",
        f"CREATE TABLE t2 (id INT) USING iceberg {modes}",
        "INSERT INTO t2 VALUES (1), (2), (3), (4)",
        "CREATE TABLE src (x INT NOT NULL) USING iceberg",
        "INSERT INTO src VALUES (1), (2)",
        "CREATE TABLE tgt (id INT NOT NULL, k INT NOT NULL, v INT NOT NULL) USING iceberg",
        "INSERT INTO tgt VALUES (1, 1, 10), (2, 2, 20), (4, 4, 40)",
    ):
        spark.sql(statement).collect()


def first_column(spark: Any, sql: str) -> list[Any]:
    return sorted(row[0] for row in spark.sql(sql).collect())


def metadata_state(warehouse: Path, name: str) -> tuple[str, Any] | None:
    folder = warehouse / "ns" / name / "metadata"
    hint = folder / "version-hint.text"
    if not hint.exists():
        return None
    location = folder / f"v{hint.read_text().strip()}.metadata.json"
    current = json.loads(location.read_text()).get("current-snapshot-id")
    return location.name, current


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_a_nested_not_in_with_a_nullable_side_is_refused(session: Any, key: str, ansi: str) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=CARD):
        session.sql(REFUSED_READS[key]).collect()


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(SPARK_READS))
def test_todays_plan_reads_sparks_rows_where_it_equals_spark(
    session: Any, key: str, ansi: str
) -> None:
    sql, spark_ids = SPARK_READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    assert first_column(session, sql) == spark_ids


def test_a_temp_view_and_a_cte_over_the_shape_are_refused(session: Any) -> None:
    seed(session, "copy-on-write")
    body = "SELECT id FROM t WHERE k NOT IN (SELECT x FROM s) OR v > 100"
    with pytest.raises(Exception, match=CARD):
        session.sql(f"WITH q AS ({body}) SELECT * FROM q").collect()
    try:
        session.sql(f"CREATE OR REPLACE TEMPORARY VIEW v1 AS {body}").collect()
    except Exception as error:
        assert CARD in str(error)
        return
    with pytest.raises(Exception, match=CARD):
        session.sql("SELECT * FROM v1").collect()


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_WRITES))
def test_a_refused_write_keeps_rows_snapshot_and_metadata(
    session: Any, warehouse: Path, key: str, mode: str, ansi: str
) -> None:
    sql, target, refusal = REFUSED_WRITES[key]
    seed(session, mode)
    rows_before = first_column(session, f"SELECT id FROM hc.ns.{target}")
    state_before = metadata_state(warehouse, target)
    assert state_before is not None
    assert state_before[1] is not None
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=refusal):
        session.sql(sql).collect()
    assert first_column(session, f"SELECT id FROM hc.ns.{target}") == rows_before
    assert metadata_state(warehouse, target) == state_before


@pytest.mark.parametrize("ansi", ANSI)
def test_a_refused_create_table_as_select_leaves_no_table(
    session: Any, warehouse: Path, ansi: str
) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=CARD):
        session.sql(
            "CREATE TABLE t3 USING iceberg AS SELECT id FROM t "
            "WHERE k NOT IN (SELECT x FROM u) OR v > 100"
        ).collect()
    assert not session.catalog.tableExists("hc.ns.t3")
    assert metadata_state(warehouse, "t3") is None
    assert not (warehouse / "ns" / "t3").exists()


def test_a_dataframe_writer_over_the_shape_is_refused(session: Any, warehouse: Path) -> None:
    seed(session, "copy-on-write")
    state_before = metadata_state(warehouse, "t2")
    with pytest.raises(Exception, match=CARD):
        session.sql("SELECT id FROM t WHERE k NOT IN (SELECT x FROM u) OR v > 100").writeTo(
            "hc.ns.t2"
        ).append()
    assert first_column(session, "SELECT id FROM hc.ns.t2") == [1, 2, 3, 4]
    assert metadata_state(warehouse, "t2") == state_before


@pytest.mark.parametrize("key", sorted(SPARK_WRITES))
def test_a_write_over_not_null_columns_stores_sparks_rows(session: Any, key: str) -> None:
    sql, target, spark_ids = SPARK_WRITES[key]
    seed(session, "copy-on-write")
    session.sql(sql).collect()
    assert first_column(session, f"SELECT id FROM hc.ns.{target}") == spark_ids


def test_the_native_door_refuses_the_shape_before_anything_is_written(tmp_path: Path) -> None:
    import repark
    from repark._native import PyReparkSession

    root = tmp_path / "native"
    root.mkdir()
    conf = {
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(root),
    }
    native = PyReparkSession.native(config=conf)
    native.register_late_catalogs(conf)
    native.create_namespace("hc", "ns", str(root / "ns"))
    previous = getattr(repark, "_ANSI_NATIVE", None)
    repark._ANSI_NATIVE = native
    shape = "SELECT id FROM hc.ns.t WHERE k NOT IN (SELECT x FROM hc.ns.u) OR v > 100"
    try:
        for statement in (
            "CREATE TABLE hc.ns.t (id INT, k INT, v INT)",
            "INSERT INTO hc.ns.t VALUES (1, 1, 10), (2, 2, 20), (3, NULL, 30), (4, 4, 40)",
            "CREATE TABLE hc.ns.u (x INT)",
            "INSERT INTO hc.ns.u VALUES (1), (2)",
            "CREATE TABLE hc.ns.t2 (id INT)",
            "INSERT INTO hc.ns.t2 VALUES (9)",
        ):
            repark.sql(statement).collect()
        state_before = metadata_state(root, "t2")
        with pytest.raises(Exception, match=CARD):
            repark.sql(shape).collect()
        with pytest.raises(Exception, match=CARD):
            repark.sql(f"INSERT INTO hc.ns.t2 {shape}").collect()
        assert [tuple(row) for row in repark.sql("SELECT * FROM hc.ns.t2").collect()] == [(9,)]
        assert metadata_state(root, "t2") == state_before
    finally:
        repark._ANSI_NATIVE = previous
