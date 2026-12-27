from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _spark_door_null_placement_1_cells as cells
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import repark
from repark.errors import IllegalArgumentException, UnsupportedOperationException
from repark.spark import SparkSession as ReparkSession

_HERE = Path(__file__).resolve().parent
_ORACLE = json.loads(
    (_HERE / "spark_door_null_placement_1_spark_oracle.json").read_text(encoding="utf-8")
)
KEY = "datafusion.sql_parser.default_null_ordering"
CARD = "AGG-ORDER-BY-ACCEPTED-1"
GROUPED = (
    "SELECT * FROM VALUES (1, 1, 10), (2, 1, CAST(NULL AS INT)), (3, 1, 30), (4, 2, 5), "
    "(5, 2, NULL), (6, 2, 20) AS v(id, g, y)"
)
SAMPLED = [
    (1, 1, 10, "a"),
    (2, 1, None, "b"),
    (3, 1, 30, None),
    (4, 2, 5, "d"),
    (5, 2, None, "e"),
    (6, 2, 20, "f"),
    (7, 1, 15, "g"),
    (8, 2, None, "h"),
    (9, 1, 25, "i"),
    (10, 2, 1, "j"),
]


def _session(tmp_path: Path, extra: dict[str, str] | None = None) -> Any:
    builder = (
        ReparkSession.builder.appName("spark-door-null-placement-1")
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(tmp_path / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
    )
    for key, value in (extra or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    spark = _session(tmp_path)
    yield spark
    spark.stop()


@pytest.fixture
def local_files(tmp_path: Path) -> Iterator[Any]:
    spark = _session(tmp_path, {"repark.sql.allowLocalFilesystemDDL": "true"})
    yield spark
    spark.stop()


def _first_column(frame: Any) -> list[Any]:
    return [row[0] for row in frame.collect()]


def test_a_stored_sort_order_is_the_one_spark_stores(session: Any, tmp_path: Path) -> None:
    cells.seed_source(session)
    spark = {name: _ORACLE[f"stored.{name}"] for name in cells.STORED_CELLS}
    stored = {
        name: cells.run_stored_cell(session, tmp_path / "wh", name) for name in cells.STORED_CELLS
    }
    differ = sorted(name for name in cells.STORED_CELLS if stored[name] != spark[name])
    assert not differ, {name: (stored[name], spark[name]) for name in differ}


@pytest.mark.parametrize("name", sorted(cells.VIEW_CELLS))
def test_a_view_road_answers_as_spark_or_refuses_in_the_users_words(
    session: Any, name: str
) -> None:
    cells.seed_source(session)
    outcome = cells.run_view_cell(session, name)
    if "answer" in outcome or name in cells.ANSWERED_VIEW_CELLS:
        assert outcome == _ORACLE[f"view-road.{name}"]
        return
    message = outcome["refused"]
    assert "NULLS FIRST" not in message and "NULLS LAST" not in message, message


def test_copy_stores_rows_in_sparks_order_for_a_bare_key(local_files: Any, tmp_path: Path) -> None:
    local_files.sql(f"CREATE NAMESPACE IF NOT EXISTS {cells.CATALOG}.db").collect()
    local_files.sql(f"CREATE TABLE {cells.CATALOG}.db.cv (id INT, y INT) USING iceberg").collect()
    local_files.sql(
        f"INSERT INTO {cells.CATALOG}.db.cv VALUES (1, 10), (2, NULL), (3, 30), (4, 5), (5, NULL)"
    ).collect()
    for name, order, expected in (
        ("asc", "y", [None, None, 5, 10, 30]),
        ("desc", "y DESC", [30, 10, 5, None, None]),
    ):
        target = tmp_path / f"{name}.parquet"
        local_files.sql(
            f"COPY (SELECT id, y FROM {cells.CATALOG}.db.cv ORDER BY {order}) "
            f"TO '{target}' STORED AS PARQUET"
        ).collect()
        assert pq.read_table(target).column("y").to_pylist() == expected, name


def _external(spark: Any, tmp_path: Path, tag: str, keys: list[int | None]) -> str:
    folder = tmp_path / f"files-{tag}"
    folder.mkdir()
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32())}), folder / "part-0.parquet")
    spark.sql(
        f"CREATE EXTERNAL TABLE npl_{tag} (k INT) STORED AS PARQUET LOCATION '{folder}' "
        "WITH ORDER (k)"
    ).collect()
    return f"npl_{tag}"


def test_a_with_order_that_does_not_match_the_file_gives_the_file_order(
    local_files: Any, tmp_path: Path
) -> None:
    table = _external(local_files, tmp_path, "nl", [1, 2, 3, None, None])
    ordered = _first_column(local_files.sql(f"SELECT k FROM {table} ORDER BY k"))
    assert ordered == [1, 2, 3, None, None]


def test_a_bare_with_order_key_is_ascending_with_nulls_first(
    local_files: Any, tmp_path: Path
) -> None:
    table = _external(local_files, tmp_path, "nf", [None, None, 1, 2, 3])
    last = _first_column(local_files.sql(f"SELECT k FROM {table} ORDER BY k NULLS LAST"))
    first = _first_column(local_files.sql(f"SELECT k FROM {table} ORDER BY k"))
    assert last == [1, 2, 3, None, None]
    assert first == [None, None, 1, 2, 3]


@pytest.mark.parametrize("value", ["nulls_max", "NULLS_MIN", "bogus-value", "nulls_first"])
def test_a_conf_set_of_another_null_ordering_is_refused_by_name(session: Any, value: str) -> None:
    with pytest.raises(IllegalArgumentException) as refused:
        session.conf.set(KEY, value)
    assert "[UNSUPPORTED_FEATURE]" in str(refused.value) and KEY in str(refused.value)
    assert _first_column(session.sql(f"SELECT id FROM ({GROUPED}) ORDER BY y, id")) == [
        2,
        5,
        4,
        1,
        6,
        3,
    ]


@pytest.mark.parametrize("statement", [f"SET {KEY} = 'nulls_last'", f"RESET {KEY}"])
def test_a_set_or_reset_of_the_null_ordering_is_refused_by_name(
    session: Any, statement: str
) -> None:
    with pytest.raises(UnsupportedOperationException) as refused:
        session.sql(statement).collect()
    assert "[UNSUPPORTED_FEATURE]" in str(refused.value) and KEY in str(refused.value)
    assert _first_column(session.sql(f"SELECT id FROM ({GROUPED}) ORDER BY y DESC, id")) == [
        3,
        6,
        1,
        4,
        2,
        5,
    ]


def test_setting_sparks_null_ordering_is_accepted(session: Any) -> None:
    session.conf.set(KEY, "nulls_min")
    session.sql(f"SET {KEY} = nulls_min").collect()
    assert _first_column(session.sql(f"SELECT id FROM ({GROUPED}) ORDER BY y, id")) == [
        2,
        5,
        4,
        1,
        6,
        3,
    ]


def test_a_builder_value_for_the_null_ordering_is_overridden_by_the_door(tmp_path: Path) -> None:
    spark = _session(tmp_path, {KEY: "nulls_max"})
    try:
        grouped = spark.sql(
            f"SELECT g, array_agg(id ORDER BY y) AS a FROM ({GROUPED}) GROUP BY g ORDER BY g"
        ).collect()
    finally:
        spark.stop()
    assert [list(row[1]) for row in grouped] == [[2, 1, 3], [5, 4, 6]], CARD


def test_a_new_session_keeps_the_doors_null_ordering(tmp_path: Path) -> None:
    spark = _session(tmp_path, {KEY: "nulls_max"})
    other = spark.newSession()
    try:
        ordered = _first_column(other.sql(f"SELECT id FROM ({GROUPED}) ORDER BY y, id"))
        grouped = other.sql(
            f"SELECT g, array_agg(id ORDER BY y) AS a FROM ({GROUPED}) GROUP BY g ORDER BY g"
        ).collect()
    finally:
        other.stop()
        spark.stop()
    assert ordered == [2, 5, 4, 1, 6, 3]
    assert [list(row[1]) for row in grouped] == [[2, 1, 3], [5, 4, 6]], CARD


def test_a_builder_value_for_a_running_session_is_refused_by_name(session: Any) -> None:
    with pytest.raises(IllegalArgumentException) as refused:
        ReparkSession.builder.config(KEY, "nulls_max").getOrCreate()
    assert "[UNSUPPORTED_FEATURE]" in str(refused.value) and KEY in str(refused.value)
    assert _first_column(session.sql(f"SELECT id FROM ({GROUPED}) ORDER BY y, id")) == [
        2,
        5,
        4,
        1,
        6,
        3,
    ]


@pytest.mark.parametrize(
    ("aggregate", "expected"),
    [
        ("array_agg(id ORDER BY y)", [[2, 1, 3], [5, 4, 6]]),
        ("array_agg(id ORDER BY y DESC)", [[3, 1, 2], [6, 4, 5]]),
        ("string_agg(CAST(id AS STRING), ',' ORDER BY y)", ["2,1,3", "5,4,6"]),
    ],
)
def test_an_aggregate_order_by_takes_the_doors_placement(
    session: Any, aggregate: str, expected: list[Any]
) -> None:
    rows = session.sql(
        f"SELECT g, {aggregate} AS a FROM ({GROUPED}) GROUP BY g ORDER BY g"
    ).collect()
    answered = [row[1] if isinstance(row[1], str) else list(row[1]) for row in rows]
    assert answered == expected, CARD


def test_each_door_keeps_its_own_null_placement(session: Any) -> None:
    spark_door = _first_column(session.sql(f"SELECT id FROM ({GROUPED}) ORDER BY y, id"))
    native_door = _first_column(
        repark.sql("SELECT id FROM (VALUES (1, 10), (2, NULL), (3, 30)) AS t(id, y) ORDER BY y")
    )
    assert spark_door == [2, 5, 4, 1, 6, 3]
    assert native_door == [1, 3, 2]


def test_sample_and_random_split_number_rows_with_nulls_first(session: Any) -> None:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {cells.CATALOG}.db").collect()
    session.sql(
        f"CREATE TABLE {cells.CATALOG}.db.sampled (id INT, g INT, y INT, s STRING) USING iceberg"
    ).collect()
    values = ", ".join(
        "(" + ", ".join("NULL" if v is None else repr(v) for v in row) + ")" for row in SAMPLED
    )
    session.sql(f"INSERT INTO {cells.CATALOG}.db.sampled VALUES {values}").collect()
    frame = session.table(f"{cells.CATALOG}.db.sampled").select("y", "id", "s")
    sampled = sorted(int(row[1]) for row in frame.sample(0.5, 7).collect())
    parts = frame.randomSplit([0.5, 0.5], 7)
    split = [sorted(int(row[1]) for row in part.collect()) for part in parts]
    assert sampled == [2, 4, 7, 8, 9]
    assert split == [[2, 4, 7, 8, 9], [1, 3, 5, 6, 10]]
