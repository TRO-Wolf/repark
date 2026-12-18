from __future__ import annotations

import datetime
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

TS = "TIMESTAMP'2024-06-15 23:59:59.999999'"
NTZ = "TIMESTAMP_NTZ'2024-06-15 23:59:59.999999'"
DAY = datetime.date(2024, 6, 15)
TEXT = "2024-06-15 23:59:59.999999"
OLD_DAY = datetime.date(2000, 1, 1)
ZONES = ["America/New_York", "Asia/Kolkata", "UTC"]
MODES = ["copy-on-write", "merge-on-read"]

SHAPES = {
    "struct": (
        "id INT, st STRUCT<d: DATE, x: STRING>",
        "(9, named_struct('d', DATE'2000-01-01', 'x', 'old'))",
        [("st", "named_struct('d', {v}, 'x', {v})")],
        "SELECT id, st.d, st.x FROM hc.ns.t",
    ),
    "array": (
        "id INT, d ARRAY<DATE>, x ARRAY<STRING>",
        "(9, array(DATE'2000-01-01'), array('old'))",
        [("d", "array({v})"), ("x", "array({v})")],
        "SELECT id, d[0], x[0] FROM hc.ns.t",
    ),
    "map_value": (
        "id INT, d MAP<STRING, DATE>, x MAP<STRING, STRING>",
        "(9, map('a', DATE'2000-01-01'), map('a', 'old'))",
        [("d", "map('a', {v})"), ("x", "map('a', {v})")],
        "SELECT id, d['a'], x['a'] FROM hc.ns.t",
    ),
    "map_key": (
        "id INT, m MAP<STRING, INT>",
        "(9, map('old', 0))",
        [("m", "map({v}, 1)")],
        "SELECT id, map_keys(m)[0] FROM hc.ns.t",
    ),
    "two_levels": (
        "id INT, st STRUCT<i: STRUCT<d: DATE>, l: ARRAY<STRUCT<x: STRING>>>",
        "(9, named_struct('i', named_struct('d', DATE'2000-01-01'), "
        "'l', array(named_struct('x', 'old'))))",
        [("st", "named_struct('i', named_struct('d', {v}), 'l', array(named_struct('x', {v})))")],
        "SELECT id, st.i.d, st.l[0].x FROM hc.ns.t",
    ),
}

KINDS = ["insert", "overwrite", "merge_insert", "merge_update", "update", "write_to"]


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("nested-timestamp-store")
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


def seed(spark: Any, shape: str, mode: str) -> None:
    columns, row, _, _ = SHAPES[shape]
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    spark.sql(f"CREATE TABLE t ({columns}) USING iceberg{props}").collect()
    spark.sql(f"INSERT INTO t VALUES {row}").collect()


def store(spark: Any, shape: str, kind: str, value: str) -> None:
    cols = [(name, template.format(v=value)) for name, template in SHAPES[shape][2]]
    values = ", ".join(expr for _, expr in cols)
    aliased = ", ".join(f"{expr} AS {name}" for name, expr in cols)
    merge = (
        "MERGE INTO t USING (SELECT {id} AS id, {aliased}) AS src ON t.id = src.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    if kind == "insert":
        spark.sql(f"INSERT INTO t SELECT 1, {values}").collect()
    elif kind == "overwrite":
        spark.sql(f"INSERT OVERWRITE t SELECT 1, {values}").collect()
    elif kind == "merge_insert":
        spark.sql(merge.format(id=1, aliased=aliased)).collect()
    elif kind == "merge_update":
        spark.sql(merge.format(id=9, aliased=aliased)).collect()
    elif kind == "update":
        sets = ", ".join(f"{name} = {expr}" for name, expr in cols)
        spark.sql(f"UPDATE t SET {sets} WHERE id = 9").collect()
    else:
        spark.sql(f"SELECT 1 AS id, {aliased}").writeTo("hc.ns.t").overwritePartitions()


def expected(shape: str, kind: str) -> list[tuple[Any, ...]]:
    new = (TEXT,) if shape == "map_key" else (DAY, TEXT)
    old = ("old",) if shape == "map_key" else (OLD_DAY, "old")
    if kind in ("merge_update", "update"):
        return [(9, *new)]
    if kind in ("insert", "merge_insert"):
        return [(1, *new), (9, *old)]
    return [(1, *new)]


def leaves(spark: Any, shape: str) -> list[tuple[Any, ...]]:
    return sorted(tuple(row) for row in spark.sql(SHAPES[shape][3]).collect())


@pytest.mark.parametrize("zone", ZONES)
@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_a_nested_timestamp_stores_sparks_session_zone_value(
    session: Any, shape: str, kind: str, zone: str
) -> None:
    session.conf.set("spark.sql.session.timeZone", zone)
    seed(session, shape, "copy-on-write")
    store(session, shape, kind, TS)
    assert leaves(session, shape) == expected(shape, kind)


@pytest.mark.parametrize("kind", ["merge_update", "update"])
@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_merge_on_read_stores_sparks_session_zone_value(
    session: Any, shape: str, kind: str
) -> None:
    session.conf.set("spark.sql.session.timeZone", "America/New_York")
    seed(session, shape, "merge-on-read")
    store(session, shape, kind, TS)
    assert leaves(session, shape) == expected(shape, kind)


@pytest.mark.parametrize("kind", ["overwrite", "update"])
@pytest.mark.parametrize("shape", ["struct", "array", "map_value"])
def test_ansi_off_stores_sparks_session_zone_value(session: Any, shape: str, kind: str) -> None:
    session.conf.set("spark.sql.session.timeZone", "America/New_York")
    session.conf.set("spark.sql.ansi.enabled", "false")
    seed(session, shape, "copy-on-write")
    store(session, shape, kind, TS)
    assert leaves(session, shape) == expected(shape, kind)


@pytest.mark.parametrize("kind", ["overwrite", "merge_insert", "update"])
@pytest.mark.parametrize("shape", ["struct", "array", "map_value"])
def test_a_nested_timestamp_ntz_stores_sparks_text(session: Any, shape: str, kind: str) -> None:
    session.conf.set("spark.sql.session.timeZone", "America/New_York")
    seed(session, shape, "copy-on-write")
    store(session, shape, kind, NTZ)
    assert leaves(session, shape) == expected(shape, kind)


CONTROLS = {
    "timestamp_leaf_overwrite": (
        "id INT, st STRUCT<d: TIMESTAMP>",
        "(9, named_struct('d', TIMESTAMP'2000-01-01 00:00:00'))",
        f"INSERT OVERWRITE t SELECT 1, named_struct('d', {TS})",
        "SELECT id, CAST(st.d AS STRING) FROM hc.ns.t",
        [(1, TEXT)],
    ),
    "timestamp_leaf_update": (
        "id INT, st STRUCT<d: TIMESTAMP>",
        "(9, named_struct('d', TIMESTAMP'2000-01-01 00:00:00'))",
        f"UPDATE t SET st = named_struct('d', {TS}) WHERE id = 9",
        "SELECT id, CAST(st.d AS STRING) FROM hc.ns.t",
        [(9, TEXT)],
    ),
    "cast_leaves_update": (
        "id INT, d MAP<STRING, DATE>, x MAP<STRING, STRING>",
        "(9, map('a', DATE'2000-01-01'), map('a', 'old'))",
        f"UPDATE t SET d = map('a', CAST({TS} AS DATE)), x = map('a', CAST({TS} AS STRING)) "
        "WHERE id = 9",
        "SELECT id, d['a'], x['a'] FROM hc.ns.t",
        [(9, DAY, TEXT)],
    ),
    "top_level_overwrite": (
        "id INT, d DATE, x STRING",
        "(9, DATE'2000-01-01', 'old')",
        f"INSERT OVERWRITE t SELECT 1, {TS}, {TS}",
        "SELECT id, d, x FROM hc.ns.t",
        [(1, DAY, TEXT)],
    ),
    "top_level_update": (
        "id INT, d DATE, x STRING",
        "(9, DATE'2000-01-01', 'old')",
        f"UPDATE t SET d = {TS}, x = {TS} WHERE id = 9",
        "SELECT id, d, x FROM hc.ns.t",
        [(9, DAY, TEXT)],
    ),
    "ntz_into_date": (
        "id INT, st STRUCT<d: DATE>",
        "(9, named_struct('d', DATE'2000-01-01'))",
        f"INSERT OVERWRITE t SELECT 1, named_struct('d', {NTZ})",
        "SELECT id, st.d FROM hc.ns.t",
        [(1, DAY)],
    ),
    "date_and_text_sources": (
        "id INT, st STRUCT<d: DATE, x: STRING>",
        "(9, named_struct('d', DATE'2000-01-01', 'x', 'old'))",
        "INSERT OVERWRITE t SELECT id, named_struct('d', DATE'2024-06-15', 'x', 'text') FROM t",
        "SELECT id, st.d, st.x FROM hc.ns.t",
        [(9, DAY, "text")],
    ),
}


@pytest.mark.parametrize("key", sorted(CONTROLS))
def test_a_write_that_equals_spark_today_stays_equal(session: Any, key: str) -> None:
    columns, row, sql, read, spark_rows = CONTROLS[key]
    session.conf.set("spark.sql.session.timeZone", "America/New_York")
    session.sql(f"CREATE TABLE t ({columns}) USING iceberg").collect()
    session.sql(f"INSERT INTO t VALUES {row}").collect()
    session.sql(sql).collect()
    assert sorted(tuple(r) for r in session.sql(read).collect()) == spark_rows
