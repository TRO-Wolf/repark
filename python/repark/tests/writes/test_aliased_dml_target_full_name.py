from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

REFUSAL = r"\[UNRESOLVED_COLUMN\.WITH_SUGGESTION\] A column, variable, or function parameter"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]
SEEDED = [(1, 1), (2, 2), (3, 3)]

REFUSED = {
    "delete_full_name": "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
    "delete_alias_same_as_table": "DELETE FROM hc.ns.t AS t WHERE hc.ns.t.k > 1",
    "delete_upper_case_name": "DELETE FROM hc.ns.t AS a WHERE HC.ns.T.K > 1",
    "delete_outer_reference": (
        "DELETE FROM hc.ns.t AS a WHERE EXISTS (SELECT 1 FROM s WHERE s.x = hc.ns.t.k)"
    ),
    "update_where": "UPDATE hc.ns.t AS a SET v = -1 WHERE hc.ns.t.k > 1",
    "update_where_in_subquery": (
        "UPDATE hc.ns.t AS a SET v = -1 WHERE hc.ns.t.k IN (SELECT x FROM s)"
    ),
    "update_set_value": "UPDATE hc.ns.t AS a SET v = hc.ns.t.v + 1 WHERE a.k > 1",
    "update_set_target": "UPDATE hc.ns.t AS a SET hc.ns.t.v = -1 WHERE a.k > 1",
}

PARTIAL_REFUSAL = r"UNRESOLVED_COLUMN|No field named"
PARTIAL = {
    "delete_namespace_and_table": "DELETE FROM hc.ns.t AS a WHERE ns.t.k > 1",
    "delete_table_name": "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
    "delete_one_part_target": "DELETE FROM t AS a WHERE t.k > 1",
    "update_set_target": "UPDATE hc.ns.t AS a SET t.v = -1 WHERE a.k > 1",
}

ANSWERED = {
    "delete_alias": ("DELETE FROM hc.ns.t AS a WHERE a.k > 1", [(1, 1)]),
    "delete_bare_column": ("DELETE FROM t AS a WHERE k > 1", [(1, 1)]),
    "delete_unaliased_full_name": ("DELETE FROM hc.ns.t WHERE hc.ns.t.k > 1", [(1, 1)]),
    "delete_unaliased_two_part": ("DELETE FROM t WHERE t.k > 1", [(1, 1)]),
    "delete_alias_in_subquery": (
        "DELETE FROM hc.ns.t AS a WHERE a.k IN (SELECT x FROM s)",
        [(1, 1)],
    ),
    "update_alias": (
        "UPDATE hc.ns.t AS a SET v = a.v + 1 WHERE a.k > 1",
        [(1, 1), (2, 3), (3, 4)],
    ),
    "update_alias_same_as_table": (
        "UPDATE hc.ns.t AS t SET v = t.v + 1 WHERE t.k > 1",
        [(1, 1), (2, 3), (3, 4)],
    ),
    "update_unaliased_full_name": (
        "UPDATE hc.ns.t SET v = hc.ns.t.v + 1 WHERE hc.ns.t.k > 1",
        [(1, 1), (2, 3), (3, 4)],
    ),
    "update_set_alias_target": (
        "UPDATE hc.ns.t AS a SET a.v = -1 WHERE a.k > 1",
        [(1, 1), (2, -1), (3, -1)],
    ),
}

METADATA_ONLY = {
    "refused": ("DELETE FROM hc.ns.t3 AS a WHERE hc.ns.t3.k = 2", None),
    "alias": ("DELETE FROM hc.ns.t3 AS a WHERE a.k = 2", [(1, 1), (3, 3)]),
    "unaliased_full_name": ("DELETE FROM hc.ns.t3 WHERE hc.ns.t3.k = 2", [(1, 1), (3, 3)]),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("aliased-dml-target-full-name")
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
    for statement in (
        f"CREATE TABLE t (k INT, v INT) USING iceberg{props}",
        "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE s (x INT) USING iceberg",
        "INSERT INTO s VALUES (2), (3)",
        f"CREATE TABLE t3 (k INT, v INT) USING iceberg PARTITIONED BY (k){props}",
        "INSERT INTO t3 VALUES (1, 1), (2, 2), (3, 3)",
    ):
        spark.sql(statement).collect()


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=repr)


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


def assert_refused_unchanged(
    spark: Any, warehouse: Path, sql: str, target: str, refusal: str = REFUSAL
) -> None:
    rows_before = stored(spark, target)
    state_before = metadata_state(warehouse, target)
    assert state_before is not None
    assert state_before[1] is not None
    with pytest.raises(Exception, match=refusal):
        spark.sql(sql).collect()
    assert stored(spark, target) == rows_before
    assert metadata_state(warehouse, target) == state_before


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED))
def test_an_aliased_target_named_by_its_table_name_is_refused_as_spark_refuses_it(
    session: Any, warehouse: Path, key: str, mode: str, ansi: str
) -> None:
    seed(session, mode)
    session.conf.set("spark.sql.ansi.enabled", ansi)
    assert_refused_unchanged(session, warehouse, REFUSED[key], "t")
    assert stored(session, "t") == SEEDED


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(PARTIAL))
def test_a_partial_table_name_is_refused_as_today_without_a_column_of_that_name(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    seed(session, mode)
    assert_refused_unchanged(session, warehouse, PARTIAL[key], "t", PARTIAL_REFUSAL)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(ANSWERED))
def test_the_alias_and_the_unaliased_full_name_store_sparks_rows(
    session: Any, key: str, mode: str
) -> None:
    sql, spark_rows = ANSWERED[key]
    seed(session, mode)
    session.sql(sql).collect()
    assert stored(session, "t") == ordered(spark_rows)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(METADATA_ONLY))
def test_the_metadata_only_delete_follows_the_same_rule(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    sql, spark_rows = METADATA_ONLY[key]
    seed(session, mode)
    if spark_rows is None:
        assert_refused_unchanged(session, warehouse, sql, "t3")
        return
    session.sql(sql).collect()
    assert stored(session, "t3") == ordered(spark_rows)


STRUCT_COLUMN_NAMED_T = {
    "one_part_target": "DELETE FROM t AS a WHERE t.k > 1",
    "full_target": "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
}


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(STRUCT_COLUMN_NAMED_T))
def test_a_partial_name_binds_a_struct_column_of_that_name_as_spark_does(
    session: Any, key: str, mode: str
) -> None:
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}')"
    )
    session.sql(f"CREATE TABLE t (k INT, t STRUCT<k: INT>) USING iceberg{props}").collect()
    session.sql(
        "INSERT INTO t VALUES (1, named_struct('k', 1)), (2, named_struct('k', 2)), "
        "(3, named_struct('k', 3))"
    ).collect()
    session.sql(STRUCT_COLUMN_NAMED_T[key]).collect()
    rows = session.sql("SELECT k, a.t.k FROM hc.ns.t AS a").collect()
    assert ordered(rows) == [(1, 1)]


NATIVE_REFUSED = [
    "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
    "DELETE FROM hc.ns.t AS t WHERE hc.ns.t.k > 1",
    "UPDATE hc.ns.t AS a SET v = -1 WHERE hc.ns.t.k > 1",
    "UPDATE hc.ns.t AS a SET v = hc.ns.t.v + 1 WHERE a.k > 1",
]

NATIVE_ALIAS = "DELETE FROM hc.ns.t AS a WHERE a.k > 1"
NATIVE_ALIAS_TODAY = (
    r"The DELETE condition name a\.k qualified by the target alias a is refused on this door: "
    r".*\(JOIN-ALIAS-NESTED-PATH-CAPTURE-1\)"
)

NATIVE_ANSWERED = {
    "unaliased_full_name": ("DELETE FROM hc.ns.t WHERE hc.ns.t.k > 1", [(1, 1)]),
    "no_alias": ("DELETE FROM hc.ns.t WHERE k > 1", [(1, 1)]),
}


def native_door(root: Path) -> Any:
    import repark
    from repark._native import PyReparkSession

    root.mkdir(parents=True, exist_ok=True)
    conf = {
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(root),
    }
    native = PyReparkSession.native(config=conf)
    native.register_late_catalogs(conf)
    native.create_namespace("hc", "ns", str(root / "ns"))
    repark._ANSI_NATIVE = native
    for statement in (
        "CREATE TABLE hc.ns.t (k INT, v INT)",
        "INSERT INTO hc.ns.t VALUES (1, 1), (2, 2), (3, 3)",
    ):
        repark.sql(statement).collect()
    return repark


@pytest.mark.parametrize("sql", NATIVE_REFUSED)
def test_the_native_door_refuses_an_aliased_target_named_in_full(tmp_path: Path, sql: str) -> None:
    import repark

    previous = getattr(repark, "_ANSI_NATIVE", None)
    try:
        door = native_door(tmp_path / "native")
        with pytest.raises(Exception, match=REFUSAL):
            door.sql(sql).collect()
        assert ordered(door.sql("SELECT * FROM hc.ns.t").collect()) == SEEDED
    finally:
        repark._ANSI_NATIVE = previous


@pytest.mark.parametrize("key", sorted(NATIVE_ANSWERED))
def test_the_native_door_answers_the_alias_and_the_unaliased_name(tmp_path: Path, key: str) -> None:
    import repark

    sql, spark_rows = NATIVE_ANSWERED[key]
    previous = getattr(repark, "_ANSI_NATIVE", None)
    try:
        door = native_door(tmp_path / "native")
        door.sql(sql).collect()
        assert ordered(door.sql("SELECT * FROM hc.ns.t").collect()) == ordered(spark_rows)
    finally:
        repark._ANSI_NATIVE = previous


def test_the_native_door_keeps_todays_refusal_of_the_alias(tmp_path: Path) -> None:
    import repark

    previous = getattr(repark, "_ANSI_NATIVE", None)
    try:
        door = native_door(tmp_path / "native")
        with pytest.raises(Exception, match=NATIVE_ALIAS_TODAY):
            door.sql(NATIVE_ALIAS).collect()
        assert ordered(door.sql("SELECT * FROM hc.ns.t").collect()) == SEEDED
    finally:
        repark._ANSI_NATIVE = previous
