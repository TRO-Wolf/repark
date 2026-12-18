from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

CARD = "DML-NESTED-TARGET-PATH-CAPTURE-1"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]
SEEDED = [(i, (i, 0), 0) for i in range(1, 7)]
EXISTS_PATH = "EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x AND a.y > 20)"
FULL_PATH = "EXISTS (SELECT 1 FROM s AS a WHERE a.x = hc.ns.t.a.x AND a.y > 20)"

REFUSED_READS = {
    "exists": f"SELECT id FROM t WHERE {EXISTS_PATH}",
    "not_exists": "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x)",
    "scalar": "SELECT id, (SELECT max(a.y) FROM s AS a WHERE a.x = t.a.x) AS m FROM t",
    "outer_alias": (
        "SELECT id FROM t AS o WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = o.a.x AND a.y > 20)"
    ),
    "cte": f"WITH q AS (SELECT id FROM t WHERE {EXISTS_PATH}) SELECT * FROM q",
    "cte_name": (
        "WITH a AS (SELECT x, y FROM s) SELECT id FROM t "
        "WHERE EXISTS (SELECT 1 FROM a WHERE a.x = t.a.x AND a.y > 20)"
    ),
    "derived_name": (
        "SELECT id FROM t WHERE EXISTS "
        "(SELECT 1 FROM (SELECT x, y FROM s) AS a WHERE a.x = t.a.x AND a.y > 20)"
    ),
    "in_subquery": (
        "SELECT id FROM t WHERE id IN (SELECT a.x FROM s AS a WHERE a.y > 20 AND a.x = t.a.x)"
    ),
    "full_name_alias": (
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u AS t WHERE t.y > 35 AND t.id = hc.ns.t.id)"
    ),
}

REFUSED_WRITES = {
    "delete": (f"DELETE FROM t WHERE {EXISTS_PATH}", "t"),
    "delete_full_name": (f"DELETE FROM t WHERE {FULL_PATH}", "t"),
    "delete_not_exists": (
        "DELETE FROM t WHERE NOT EXISTS (SELECT 1 FROM s AS a WHERE a.x = hc.ns.t.a.x)",
        "t",
    ),
    "update": (f"UPDATE t SET v = 1 WHERE {FULL_PATH}", "t"),
    "insert": (f"INSERT INTO t2 SELECT id FROM t WHERE {EXISTS_PATH}", "t2"),
    "overwrite": (f"INSERT OVERWRITE t2 SELECT id FROM t WHERE {EXISTS_PATH}", "t2"),
    "merge_source": (
        f"MERGE INTO t2 USING (SELECT id FROM t WHERE {EXISTS_PATH}) AS src "
        "ON t2.id = src.id WHEN NOT MATCHED THEN INSERT *",
        "t2",
    ),
}

ANSWERED_READS = {
    "path_outside_subquery": (
        "SELECT id FROM t WHERE t.a.x IN (SELECT x FROM s AS a WHERE a.y > 20)",
        [(2,), (4,)],
    ),
    "no_subquery": ("SELECT id FROM t WHERE t.a.x > 4", [(5,), (6,)]),
    "inner_alias": (
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.y > 20 AND a.x = 2)",
        [(i,) for i in range(1, 7)],
    ),
    "inner_table_full_name": (
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE hc.ns.s.x = t.id AND hc.ns.s.y > 20)",
        [(2,), (4,)],
    ),
}

SPARK_DELETED_PATH = [(i, (i, 0), 0) for i in (1, 3, 5, 6)]


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("subquery-nested-path-capture")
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
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    values = ", ".join(f"({i}, named_struct('x', {i}, 'y', 0), 0)" for i in range(1, 7))
    for statement in (
        f"CREATE TABLE t (id INT, a STRUCT<x: INT, y: INT>, v INT) USING iceberg{props}",
        f"INSERT INTO t VALUES {values}",
        "CREATE TABLE s (x INT, y INT) USING iceberg",
        "INSERT INTO s VALUES (2, 30), (4, 40), (9, 90), (1, 5)",
        "CREATE TABLE u (id INT, y INT) USING iceberg",
        "INSERT INTO u VALUES (1, 30), (2, 40)",
        f"CREATE TABLE t2 (id INT) USING iceberg{props}",
        "INSERT INTO t2 VALUES (99)",
    ):
        spark.sql(statement).collect()


def plain(value: Any) -> Any:
    if hasattr(value, "asDict"):
        return tuple(plain(item) for item in value.asDict().values())
    if isinstance(value, dict):
        return tuple(plain(item) for item in value.values())
    return value


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(plain(value) for value in row) for row in rows), key=repr)


def stored(spark: Any, name: str) -> list[tuple[Any, ...]]:
    return ordered(spark.sql(f"SELECT * FROM hc.ns.{name}").collect())


def metadata_state(warehouse: Path, name: str) -> tuple[str, Any] | None:
    folder = warehouse / "ns" / name / "metadata"
    hint = folder / "version-hint.text"
    if not hint.exists():
        return None
    location = folder / f"v{hint.read_text().strip()}.metadata.json"
    current = json.loads(location.read_text()).get("current-snapshot-id")
    return location.name, current


def tables(spark: Any) -> list[str]:
    return sorted(row[1] for row in spark.sql("SHOW TABLES IN hc.ns").collect())


def assert_refused_unchanged(spark: Any, warehouse: Path, run: Any, target: str) -> None:
    rows_before = stored(spark, target)
    state_before = metadata_state(warehouse, target)
    assert state_before is not None
    assert state_before[1] is not None
    with pytest.raises(Exception, match=CARD):
        run()
    assert stored(spark, target) == rows_before
    assert metadata_state(warehouse, target) == state_before


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_a_nested_path_captured_by_a_subquery_relation_is_refused_on_read(
    session: Any, key: str, ansi: str
) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=CARD):
        session.sql(REFUSED_READS[key]).collect()


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_WRITES))
def test_a_refused_write_changes_nothing(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    sql, target = REFUSED_WRITES[key]
    seed(session, mode)
    assert_refused_unchanged(session, warehouse, lambda: session.sql(sql).collect(), target)
    assert stored(session, "t") == SEEDED


def test_a_dataframe_writer_over_the_shape_appends_nothing(session: Any, warehouse: Path) -> None:
    seed(session, "copy-on-write")
    assert_refused_unchanged(
        session,
        warehouse,
        lambda: session.sql(f"SELECT id FROM t WHERE {EXISTS_PATH}").writeTo("t2").append(),
        "t2",
    )


def test_a_refused_create_table_as_select_leaves_no_table(session: Any) -> None:
    seed(session, "copy-on-write")
    before = tables(session)
    with pytest.raises(Exception, match=CARD):
        session.sql(
            f"CREATE TABLE t3 USING iceberg AS SELECT id FROM t WHERE {EXISTS_PATH}"
        ).collect()
    assert tables(session) == before
    assert "t3" not in before


@pytest.mark.parametrize("key", sorted(ANSWERED_READS))
def test_a_path_without_a_clash_reads_sparks_rows(session: Any, key: str) -> None:
    sql, spark_rows = ANSWERED_READS[key]
    seed(session, "copy-on-write")
    assert ordered(session.sql(sql).collect()) == spark_rows


@pytest.mark.parametrize("mode", MODES)
def test_a_delete_with_the_path_outside_the_subquery_stores_sparks_rows(
    session: Any, mode: str
) -> None:
    seed(session, mode)
    session.sql("DELETE FROM t WHERE t.a.x IN (SELECT x FROM s AS a WHERE a.y > 20)").collect()
    assert stored(session, "t") == SPARK_DELETED_PATH


@pytest.mark.parametrize("mode", MODES)
def test_the_map_subscript_form_stores_sparks_rows(session: Any, mode: str) -> None:
    props = f" TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = '{mode}')"
    values = ", ".join(f"({i}, map('x', {i}))" for i in range(1, 7))
    for statement in (
        f"CREATE TABLE t (id INT, p MAP<STRING, INT>) USING iceberg{props}",
        f"INSERT INTO t VALUES {values}",
        "CREATE TABLE u (k INT, v INT) USING iceberg",
        "INSERT INTO u VALUES (2, 25), (4, 30), (9, 90), (1, 5)",
    ):
        session.sql(statement).collect()
    exists = "EXISTS (SELECT 1 FROM u AS t WHERE t.k = hc.ns.t.p['x'] AND t.v > 20)"
    assert ordered(session.sql(f"SELECT id FROM t WHERE {exists}").collect()) == [(2,), (4,)]
    session.sql(f"DELETE FROM t WHERE {exists}").collect()
    assert [row[0] for row in stored(session, "t")] == [1, 3, 5, 6]


def native_door(root: Path) -> Any:
    from repark._native import PyReparkSession

    conf = {
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(root),
    }
    native = PyReparkSession.native(config=conf)
    native.register_late_catalogs(conf)
    native.create_namespace("hc", "ns", str(root / "ns"))
    return native


def test_the_native_door_refuses_the_shape_and_keeps_the_rows(tmp_path: Path) -> None:
    import repark

    root = tmp_path / "native"
    root.mkdir()
    previous = getattr(repark, "_ANSI_NATIVE", None)
    repark._ANSI_NATIVE = native_door(root)
    try:
        values = ", ".join(f"({i}, named_struct('x', {i}, 'y', 0), 0)" for i in range(1, 7))
        for statement in (
            "CREATE TABLE hc.ns.t (id INT, a STRUCT<x: INT, y: INT>, v INT)",
            f"INSERT INTO hc.ns.t VALUES {values}",
            "CREATE TABLE hc.ns.s (x INT, y INT)",
            "INSERT INTO hc.ns.s VALUES (2, 30), (4, 40), (9, 90), (1, 5)",
        ):
            repark.sql(statement).collect()
        exists = "EXISTS (SELECT 1 FROM hc.ns.s AS a WHERE a.x = hc.ns.t.a.x AND a.y > 20)"
        for sql in (
            f"DELETE FROM hc.ns.t WHERE {exists}",
            f"SELECT id FROM hc.ns.t WHERE {exists}",
            "SELECT id FROM hc.ns.t WHERE EXISTS (SELECT 1 FROM hc.ns.s AS a WHERE a.x = t.a.x)",
        ):
            with pytest.raises(Exception, match=CARD):
                repark.sql(sql).collect()
        ids = ordered(repark.sql("SELECT id FROM hc.ns.t").collect())
        assert ids == [(i,) for i in range(1, 7)]
        control = "SELECT id FROM hc.ns.t WHERE id IN (SELECT x FROM hc.ns.s AS a WHERE a.y > 20)"
        assert ordered(repark.sql(control).collect()) == [(2,), (4,)]
    finally:
        repark._ANSI_NATIVE = previous
