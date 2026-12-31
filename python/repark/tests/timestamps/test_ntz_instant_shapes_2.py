from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest

from repark import ReparkSession
from repark.spark import functions, types

_UTC = dt.UTC
_GAP = dt.datetime(2024, 3, 10, 2, 30)
_GAP_FORWARD = dt.datetime(2024, 3, 10, 3, 30)
_OVERLAP = dt.datetime(2024, 11, 3, 1, 30)
_SUMMER = dt.datetime(2024, 6, 1, 12, 0)
_WALLS = [_GAP, _GAP_FORWARD, _OVERLAP, _SUMMER]
_INSTANTS = [
    dt.datetime(2024, 3, 10, 8, 0, tzinfo=_UTC),
    dt.datetime(2024, 3, 10, 8, 0, tzinfo=_UTC),
    dt.datetime(2024, 11, 3, 6, 30, tzinfo=_UTC),
    dt.datetime(2024, 6, 1, 16, 0, tzinfo=_UTC),
]
_TEXTS = ["0001-01-01 00:00:00", "2024-04-07 01:45:00", "9999-12-31 23:59:59"]
_DUBLIN = (
    "SELECT count(*) AS c FROM f "
    "WHERE CAST(s AS TIMESTAMP_NTZ) IN ('2024-04-07 01:45:00 Europe/Dublin')"
)


def _session(warehouse: Path, ansi: str, built: bool) -> ReparkSession:
    builder = (
        ReparkSession.builder.appName("ntz-instant-shapes-2")
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", ansi)
    )
    if built:
        builder = builder.config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    session = builder.getOrCreate()
    session.register_memory_catalog("sc", str(warehouse))
    schema = types.StructType(
        [
            types.StructField("id", types.IntegerType(), False),
            types.StructField("n", types.TimestampNTZType(), True),
            types.StructField("l", types.TimestampType(), True),
        ]
    )
    rows = [(index + 1, _WALLS[index], _INSTANTS[index]) for index in range(4)]
    session.createDataFrame(rows, schema).createOrReplaceTempView("t")
    texts = types.StructType(
        [
            types.StructField("id", types.IntegerType(), False),
            types.StructField("s", types.StringType(), True),
        ]
    )
    session.createDataFrame(
        [(index + 1, text) for index, text in enumerate(_TEXTS)], texts
    ).createOrReplaceTempView("f")
    return session


def _kind_session(warehouse: Path, ansi: str, kind: str) -> ReparkSession:
    session = _session(warehouse, ansi, built=kind == "built")
    if kind == "run-time-set":
        session.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
    return session


def _ids(session: ReparkSession, sql: str) -> list[int]:
    return [row[0] for row in session.sql(sql).collect()]


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_merge_insert_of_a_wall_into_an_instant_column_stores_the_instant_the_zone_reads(
    ansi: str, tmp_path: Path
) -> None:
    session = _session(tmp_path, ansi, built=True)
    try:
        session.sql("CREATE NAMESPACE IF NOT EXISTS sc.db")
        session.sql("CREATE TABLE sc.db.m (id INT, v TIMESTAMP_LTZ) USING iceberg").collect()
        session.sql(
            "MERGE INTO sc.db.m g USING (SELECT id, n AS e FROM t) r ON g.id = r.id "
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (r.id, r.e)"
        ).collect()
        stored = session.sql("SELECT id, unix_micros(v) AS m FROM sc.db.m ORDER BY id")
        assert [tuple(row) for row in stored.collect()] == [
            (1, 1_710_055_800_000_000),
            (2, 1_710_055_800_000_000),
            (3, 1_730_611_800_000_000),
            (4, 1_717_257_600_000_000),
        ]
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_qualified_using_key_returns_its_own_sides_wall(ansi: str, tmp_path: Path) -> None:
    session = _session(tmp_path, ansi, built=True)
    try:
        frame = session.sql(
            "SELECT q.v FROM (SELECT id AS x, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p "
            "LEFT JOIN (SELECT id AS y, n AS v FROM t) q USING (v)"
        )
        assert frame.dtypes == [("v", "timestamp_ntz")]
        assert sorted(row[0] for row in frame.collect()) == [
            _GAP,
            _GAP,
            _GAP_FORWARD,
            _GAP_FORWARD,
            _SUMMER,
            _OVERLAP,
        ]
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_not_in_of_one_gap_instant_keeps_the_rows_its_in_leaves(ansi: str, tmp_path: Path) -> None:
    session = _session(tmp_path, ansi, built=True)
    try:
        listed = "n {} (TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC')"
        sql = "SELECT id FROM t WHERE {} ORDER BY id"
        assert _ids(session, sql.format(listed.format("IN"))) == [2]
        assert _ids(session, sql.format(listed.format("NOT IN"))) == [1, 3, 4]
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_constant_behind_limit_offset_or_group_by_meets_a_made_key_as_a_wall(
    ansi: str, tmp_path: Path
) -> None:
    session = _session(tmp_path, ansi, built=True)
    try:
        made = "(SELECT id, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p"
        limited = "(SELECT TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v FROM t LIMIT 3 OFFSET 1) q"
        grouped = (
            "(SELECT v FROM (SELECT TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v, id FROM t) "
            "GROUP BY v) q"
        )
        joined = "SELECT p.id FROM {} JOIN {} ON p.v = q.v"
        assert _ids(session, joined.format(made, limited)) == [2, 2, 2]
        assert _ids(session, joined.format(made, grouped)) == [2]
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_cast_of_an_nvl_of_a_gap_wall_and_an_instant_moves_the_wall(
    ansi: str, tmp_path: Path
) -> None:
    session = _session(tmp_path, ansi, built=True)
    try:
        frame = session.sql(
            "SELECT CAST(nvl(nvl(make_timestamp_ntz(2024, 3, 10, 2, 30, 0), "
            "TRY_CAST(l AS TIMESTAMP)), TIMESTAMP '2024-09-08 03:30:00.000000 GMT') "
            "AS TIMESTAMP_NTZ) AS c FROM t"
        )
        assert frame.dtypes == [("c", "timestamp_ntz")]
        assert [row[0] for row in frame.collect()] == [_GAP_FORWARD] * 4
    finally:
        session.stop()


@pytest.mark.parametrize("built", [True, False])
def test_far_year_text_beside_try_cast_keeps_its_microseconds_with_ansi_on(
    built: bool, tmp_path: Path
) -> None:
    session = _session(tmp_path, "true", built=built)
    try:
        frame = session.sql(
            "SELECT id, CAST(nullif('2024-04-07 01:45:00', TRY_CAST(s AS TIMESTAMP_NTZ)) "
            "AS STRING) AS c FROM f ORDER BY id"
        )
        assert [row[1] for row in frame.collect()] == [
            "2024-04-07 01:45:00",
            None,
            "2024-04-07 01:45:00",
        ]
        assert _ids(session, _DUBLIN) == [1]
    finally:
        session.stop()


@pytest.mark.parametrize("built", [True, False])
def test_zoned_text_in_a_list_beside_a_wall_compares_as_text_with_ansi_off(
    built: bool, tmp_path: Path
) -> None:
    session = _session(tmp_path, "false", built=built)
    try:
        assert _ids(session, _DUBLIN) == [0]
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_an_nvl2_over_a_rendered_nvl_of_instants_stays_an_instant_outside_a_built_session(
    ansi: str, tmp_path: Path
) -> None:
    session = _session(tmp_path, ansi, built=False)
    try:
        frame = session.sql("SELECT nvl2(l, nvl(l, CAST(n AS TIMESTAMP)), n) AS c FROM t")
        assert frame.dtypes == [("c", "timestamp")]
    finally:
        session.stop()


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_a_cast_of_an_ifnull_with_a_literal_first_is_not_null_outside_a_built_session(
    ansi: str, tmp_path: Path
) -> None:
    session = _session(tmp_path, ansi, built=False)
    try:
        frame = session.sql(
            "SELECT CAST(ifnull(TIMESTAMP_NTZ '2024-03-10 02:30:00', n) AS TIMESTAMP_NTZ) AS c "
            "FROM t"
        )
        assert frame.schema["c"].nullable is False
        assert [row[0] for row in frame.collect()] == [_GAP] * 4
    finally:
        session.stop()


_CASE_ROWS = [
    (2, dt.datetime(2024, 3, 10, 2, 0), dt.datetime(2024, 3, 10, 7, 0, tzinfo=_UTC)),
    (8, dt.datetime(2024, 11, 3, 1, 0), dt.datetime(2024, 11, 3, 6, 0, tzinfo=_UTC)),
    (61, dt.datetime(1, 1, 1, 0, 0), dt.datetime(1, 1, 2, 12, 0, tzinfo=_UTC)),
    (70, dt.datetime(9999, 12, 30, 12, 0), dt.datetime(9999, 12, 30, 12, 0, tzinfo=_UTC)),
]
_CASE_COLUMN = (
    "CASE WHEN id % 3 = 0 THEN NULL WHEN id % 3 = 1 THEN '2024-11-03 05:30:00-03:30' ELSE l END = n"
)
_CASE_CONSTANTS = (
    "SELECT id, CASE WHEN id % 3 = 0 THEN '2024-10-27 00:30:00 Europe/Berlin' "
    "WHEN id % 3 = 1 THEN '2024-03-31 01:00:00+00:00' "
    "ELSE TIMESTAMP_LTZ '2024-03-31 01:00:00 Europe/Berlin' END "
    "= n - INTERVAL '45' MINUTE AS c FROM w ORDER BY id"
)


@pytest.mark.parametrize("kind", ["default", "run-time-set", "built"])
@pytest.mark.parametrize(
    ("ansi", "expected"),
    [("false", [False, True, False, False]), ("true", [True, False, False, False])],
)
def test_a_case_of_text_and_an_instant_compared_with_a_wall_answers_as_spark(
    ansi: str, expected: list[bool], kind: str, tmp_path: Path
) -> None:
    session = _kind_session(tmp_path, ansi, kind)
    try:
        schema = types.StructType(
            [
                types.StructField("id", types.IntegerType(), False),
                types.StructField("n", types.TimestampNTZType(), True),
                types.StructField("l", types.TimestampType(), True),
            ]
        )
        frame = session.createDataFrame(_CASE_ROWS, schema)
        frame.createOrReplaceTempView("w")
        rows = frame.select("id", functions.expr(_CASE_COLUMN).alias("c")).orderBy("id").collect()
        assert [row[1] for row in rows] == expected
        assert [row[1] for row in session.sql(_CASE_CONSTANTS).collect()] == [False] * 4
    finally:
        session.stop()


@pytest.mark.parametrize("kind", ["default", "run-time-set", "built"])
def test_text_beside_a_timestamp_in_a_list_of_dates_compares_as_text_with_ansi_off(
    kind: str, tmp_path: Path
) -> None:
    session = _kind_session(tmp_path, "false", kind)
    try:
        listed = (
            "CASE WHEN id = 4 THEN 'not a time' ELSE n END "
            "IN (DATE '2024-03-10', DATE '2024-11-03')"
        )
        assert _ids(session, f"SELECT id FROM t WHERE {listed}") == []
        session.sql("CREATE NAMESPACE IF NOT EXISTS sc.db")
        session.sql("CREATE TABLE sc.db.d USING iceberg AS SELECT id, n FROM t").collect()
        session.sql(f"DELETE FROM sc.db.d WHERE {listed}").collect()
        assert _ids(session, "SELECT id FROM sc.db.d ORDER BY id") == [1, 2, 3, 4]
    finally:
        session.stop()
