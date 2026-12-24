from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark import functions as sf
from repark.spark.window import Window

_KEY = "datafusion.optimizer.enable_window_limits"
_RUNS = 10
_LIMIT = 9
_HIGH_KEY = 5
_LOW_KEY = 1
_HIGH_IDS = range(400)
_LOW_IDS = range(1000, 1200)
_EVERY_ROW_BEFORE = 10**6
_FRAMES = [
    ("ROWS BETWEEN 2 PRECEDING AND CURRENT ROW", 2, 0),
    ("ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING", 0, 2),
    ("ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", 1, 1),
    ("ROWS UNBOUNDED PRECEDING", _EVERY_ROW_BEFORE, 0),
]
_FRAME_IDS = ["two_preceding", "two_following", "one_each_side", "running_rows"]
_QUERY = "SELECT id, sum(id) OVER (PARTITION BY k ORDER BY id {frame}) AS s FROM wl_rows"
_WINDOW_NODE = "WindowAggExec"


@pytest.fixture(scope="module")
def source(tmp_path_factory: pytest.TempPathFactory) -> Path:
    folder = tmp_path_factory.mktemp("window_limit_frames") / "rows"
    folder.mkdir()
    even = [n for n in _HIGH_IDS if n % 2 == 0]
    odd = [n for n in _HIGH_IDS if n % 2 == 1]
    low = list(_LOW_IDS)
    first = pa.table(
        {"id": pa.array(even, pa.int64()), "k": pa.array([_HIGH_KEY] * len(even), pa.int64())}
    )
    second = pa.table(
        {
            "id": pa.array(odd + low, pa.int64()),
            "k": pa.array([_HIGH_KEY] * len(odd) + [_LOW_KEY] * len(low), pa.int64()),
        }
    )
    pq.write_table(first, folder / "part-0.parquet")
    pq.write_table(second, folder / "part-1.parquet")
    return folder


@pytest.fixture
def native() -> Iterator[Any]:
    yield PyReparkSession.native()


def _expected(identity: int, before: int, after: int) -> int:
    ids = _LOW_IDS if identity in _LOW_IDS else _HIGH_IDS
    return sum(range(max(identity - before, ids[0]), min(identity + after, ids[-1]) + 1))


def _first_id(identity: int) -> int:
    return (_LOW_IDS if identity in _LOW_IDS else _HIGH_IDS)[0]


def _position(identity: int) -> int:
    return identity - _first_id(identity) + 1


def _previous(identity: int) -> int | None:
    return None if identity == _first_id(identity) else identity - 1


def _running(identity: int) -> int:
    return _expected(identity, _EVERY_ROW_BEFORE, 0)


def _spark_door(spark: ReparkSession, source: Path, text: str) -> list[tuple[Any, ...]]:
    spark.read.parquet(str(source)).createOrReplaceTempView("wl_rows")
    return [tuple(row.values()) for row in spark.sql(text).toArrow().to_pylist()]


def _native_door(native: Any, source: Path, text: str) -> list[tuple[Any, ...]]:
    native.create_or_replace_temp_view("wl_rows", native.read_parquet(str(source)))
    return [tuple(row.values()) for row in pa.table(native.sql(text)).to_pylist()]


def _fetch_below_window(rows: list[tuple[Any, ...]]) -> bool:
    plan = "\n".join(str(value) for row in rows for value in row)
    assert _WINDOW_NODE in plan
    below = plan.rsplit(_WINDOW_NODE, 1)[-1]
    return "fetch=" in below or "TopK" in below


def _wrong(rows: list[tuple[Any, ...]], before: int, after: int) -> list[tuple[Any, ...]]:
    return [row for row in rows if int(row[-1]) != _expected(int(row[0]), before, after)]


def test_the_two_files_hold_what_the_cells_need(source: Path) -> None:
    first = pq.read_table(source / "part-0.parquet")
    second = pq.read_table(source / "part-1.parquet")
    assert (first.num_rows, set(first.column("k").to_pylist())) == (200, {_HIGH_KEY})
    assert (second.num_rows, set(second.column("k").to_pylist())) == (400, {_HIGH_KEY, _LOW_KEY})


@pytest.mark.parametrize(("frame", "before", "after"), _FRAMES, ids=_FRAME_IDS)
def test_a_limited_window_frame_keeps_every_row_its_whole_frame_on_both_doors(
    spark: ReparkSession,
    native: Any,
    source: Path,
    frame: str,
    before: int,
    after: int,
) -> None:
    text = _QUERY.format(frame=frame)
    limited = f"{text} LIMIT {_LIMIT}"
    for door, session in ((_spark_door, spark), (_native_door, native)):
        everything = door(session, source, text)
        assert len(everything) == len(_HIGH_IDS) + len(_LOW_IDS)
        assert _wrong(everything, before, after) == []
        answers = [door(session, source, limited) for _ in range(_RUNS)]
        assert [len(answer) for answer in answers] == [_LIMIT] * _RUNS
        assert [_wrong(answer, before, after) for answer in answers] == [[]] * _RUNS


def test_frame_calls_over_a_limited_window_keep_every_row_its_whole_frame(
    spark: ReparkSession, source: Path
) -> None:
    frame = spark.read.parquet(str(source))
    window = Window.partitionBy("k").orderBy("id").rowsBetween(-2, 0)
    moving = frame.select("id", sf.sum("id").over(window).alias("s"))
    wide = frame.withColumn("s", sf.sum("id").over(window))
    for _ in range(_RUNS):
        answers = [
            [tuple(row) for row in moving.limit(_LIMIT).collect()],
            [tuple(row) for row in moving.take(_LIMIT)],
            [tuple(row) for row in moving.head(_LIMIT)],
            [tuple(row) for row in moving.limit(_LIMIT).toPandas().itertuples(index=False)],
            [tuple(row) for row in wide.limit(_LIMIT).collect()],
        ]
        assert [len(answer) for answer in answers] == [_LIMIT] * len(answers)
        assert [_wrong(answer, 2, 0) for answer in answers] == [[]] * len(answers)


def test_ranking_and_running_columns_of_the_frame_api_keep_their_values_under_a_limit(
    spark: ReparkSession, source: Path
) -> None:
    frame = spark.read.parquet(str(source))
    window = Window.partitionBy("k").orderBy("id")
    cells: list[tuple[Any, Callable[[int], int | None]]] = [
        (sf.row_number().over(window), _position),
        (sf.rank().over(window), _position),
        (sf.lag("id").over(window), _previous),
        (sf.sum("id").over(window), _running),
    ]
    for column, due in cells:
        for _ in range(_RUNS):
            rows = [
                tuple(row) for row in frame.select("id", column.alias("s")).limit(_LIMIT).collect()
            ]
            assert len(rows) == _LIMIT
            assert [row for row in rows if row[1] != due(int(row[0]))] == []


def test_an_insert_of_a_limited_window_stores_true_window_values(
    spark_with_warehouse: ReparkSession, source: Path
) -> None:
    session = spark_with_warehouse
    session.read.parquet(str(source)).createOrReplaceTempView("wl_rows")
    session.sql("CREATE TABLE mem.ns.wl_stored (id BIGINT, s BIGINT) USING iceberg")
    text = _QUERY.format(frame=_FRAMES[0][0])
    for _ in range(_RUNS):
        session.sql(f"INSERT INTO mem.ns.wl_stored {text} LIMIT {_LIMIT}")
    stored = session.sql("SELECT id, s FROM mem.ns.wl_stored").toArrow().to_pylist()
    rows = [tuple(row.values()) for row in stored]
    assert len(rows) == _LIMIT * _RUNS
    assert _wrong(rows, 2, 0) == []


def test_only_its_own_key_turns_the_window_limit_on_on_both_doors(
    spark: ReparkSession, native: Any, source: Path
) -> None:
    explain = f"EXPLAIN {_QUERY.format(frame=_FRAMES[0][0])} LIMIT {_LIMIT}"
    assert not _fetch_below_window(_spark_door(spark, source, explain))
    assert not _fetch_below_window(_native_door(native, source, explain))
    spark.conf.set(_KEY, "true")
    pa.table(native.sql(f"SET {_KEY} = true"))
    assert _fetch_below_window(_spark_door(spark, source, explain))
    assert _fetch_below_window(_native_door(native, source, explain))
