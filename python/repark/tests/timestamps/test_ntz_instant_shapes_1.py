from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest

from repark import ReparkSession
from repark.spark import types

_UTC = dt.UTC
_WALLS = [
    dt.datetime(2024, 3, 10, 2, 30),
    dt.datetime(2024, 3, 10, 3, 30),
    dt.datetime(2024, 11, 3, 1, 30),
    dt.datetime(2024, 6, 1, 12, 0),
]
_INSTANTS = [
    dt.datetime(2024, 3, 10, 8, 0, tzinfo=_UTC),
    dt.datetime(2024, 3, 10, 8, 0, tzinfo=_UTC),
    dt.datetime(2024, 11, 3, 6, 30, tzinfo=_UTC),
    dt.datetime(2024, 6, 1, 16, 0, tzinfo=_UTC),
]


def _built(warehouse: Path, ansi: str) -> ReparkSession:
    session = (
        ReparkSession.builder.appName("ntz-instant-shapes-1")
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", ansi)
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .getOrCreate()
    )
    session.register_memory_catalog("sc", str(warehouse))
    schema = types.StructType(
        [
            types.StructField("id", types.IntegerType(), False),
            types.StructField("n", types.TimestampNTZType(), False),
            types.StructField("l", types.TimestampType(), False),
        ]
    )
    rows = [(index + 1, _WALLS[index], _INSTANTS[index]) for index in range(4)]
    session.createDataFrame(rows, schema).createOrReplaceTempView("t")
    return session


_JOIN = (
    "SELECT * FROM (SELECT id AS x, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p RIGHT JOIN "
    "(SELECT id AS y, TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v FROM t) q USING (v)"
)


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_select_expr_relative_to_now_does_not_name_the_wall_bound_call(
    ansi: str, tmp_path: Path
) -> None:
    session = _built(tmp_path, ansi)
    try:
        frame = session.table("t").selectExpr("id", "n > current_timestamp() - INTERVAL 800 DAYS")
        assert not any("__repark_wall_bound__" in name for name in frame.columns)
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_join_of_an_instant_made_from_a_wall_with_a_constant_wall_matches_that_wall_only(
    ansi: str, tmp_path: Path
) -> None:
    session = _built(tmp_path, ansi)
    try:
        answered = session.sql(_JOIN)
        assert sorted(row["x"] for row in answered.collect()) == [2, 2, 2, 2]
        assert dict(answered.dtypes)["v"] == "timestamp_ntz"
        session.sql("CREATE NAMESPACE IF NOT EXISTS sc.db")
        session.sql(f"CREATE TABLE sc.db.j USING iceberg AS {_JOIN}").collect()
        stored = session.table("sc.db.j")
        assert sorted(row["x"] for row in stored.collect()) == [2, 2, 2, 2]
        assert dict(stored.dtypes)["v"] == "timestamp_ntz"
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_stored_nullif_of_a_wall_and_an_instant_keeps_the_wall_type(
    ansi: str, tmp_path: Path
) -> None:
    session = _built(tmp_path, ansi)
    try:
        session.sql("CREATE NAMESPACE IF NOT EXISTS sc.db")
        session.sql(
            "CREATE TABLE sc.db.nf USING iceberg AS SELECT id, "
            "nullif(n, TIMESTAMP_LTZ '2024-06-01 16:00:00 UTC') AS v FROM t"
        ).collect()
        stored = session.table("sc.db.nf")
        assert dict(stored.dtypes)["v"] == "timestamp_ntz"
        nulls = sorted(row["id"] for row in stored.where("v IS NULL").collect())
        assert nulls == [4]
    finally:
        session.stop()
