from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from repark import ReparkSession
from repark._native import PyReparkSession

_JOIN_KEY = "datafusion.optimizer.enable_join_dynamic_filter_pushdown"
_UMBRELLA_KEY = "datafusion.optimizer.enable_dynamic_filter_pushdown"
_DYNAMIC_FILTER = "DynamicFilter"
_RUNS = 5
_ROWS = 1000
_GROUP = 500
_DISTINCT = 50
_SMALL = [1, 2, None, None]
_SET_CELLS = [
    ("SELECT i FROM jf_big INTERSECT SELECT k FROM jf_small", [[None], [1], [2]]),
    ("SELECT k FROM jf_small EXCEPT SELECT i FROM jf_big", []),
    ("SELECT i FROM jf_big WHERE i < 4 OR i IS NULL EXCEPT SELECT k FROM jf_small", [[0], [3]]),
    ("SELECT i FROM jf_big INTERSECT ALL SELECT k FROM jf_small", [[None], [None], [1], [2]]),
    ("SELECT k FROM jf_small EXCEPT ALL SELECT i FROM jf_big", []),
]
_JOIN_CELLS = [
    ("SELECT count(*) FROM jf_big a JOIN jf_small b ON a.i {eq} b.k", [[1020]]),
    (
        "SELECT count(*) FROM jf_big a WHERE EXISTS (SELECT 1 FROM jf_small b WHERE a.i {eq} b.k)",
        [[520]],
    ),
    (
        "SELECT count(*) FROM jf_small b "
        "WHERE NOT EXISTS (SELECT 1 FROM jf_big a WHERE a.i {eq} b.k)",
        [[0]],
    ),
    (
        "SELECT count(*), count(a.id) FROM jf_small b LEFT JOIN jf_big a ON a.i {eq} b.k",
        [[1020, 1020]],
    ),
]
_SET_IDS = ["intersect", "except_small_big", "except_big_small", "intersect_all", "except_all"]
_JOIN_IDS = ["inner", "exists", "not_exists", "left"]
_EXPLAIN = "EXPLAIN SELECT count(*) FROM jf_big a JOIN jf_small b ON a.i = b.k"


@pytest.fixture(scope="module")
def sources(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("join_filter_null_keys")
    big, small = root / "big", root / "small"
    big.mkdir()
    small.mkdir()
    ids = list(range(_ROWS))
    keys = [n % _DISTINCT if n < _GROUP else None for n in ids]
    table = pa.table({"id": pa.array(ids, pa.int64()), "i": pa.array(keys, pa.int64())})
    pq.write_table(table, big / "part-0.parquet", row_group_size=_GROUP)
    pq.write_table(pa.table({"k": pa.array(_SMALL, pa.int64())}), small / "part-0.parquet")
    return {"jf_big": big, "jf_small": small}


@pytest.fixture
def native() -> Iterator[Any]:
    yield PyReparkSession.native()


def _sorted_rows(table: pa.Table) -> list[list[Any]]:
    rows = [list(row.values()) for row in table.to_pylist()]
    return sorted(rows, key=lambda row: [(value is not None, value) for value in row])


def _spark_door(spark: ReparkSession, sources: dict[str, Path], text: str) -> list[list[Any]]:
    for name, folder in sources.items():
        spark.read.parquet(str(folder)).createOrReplaceTempView(name)
    return _sorted_rows(spark.sql(text).toArrow())


def _native_door(native: Any, sources: dict[str, Path], text: str) -> list[list[Any]]:
    for name, folder in sources.items():
        native.create_or_replace_temp_view(name, native.read_parquet(str(folder)))
    return _sorted_rows(pa.table(native.sql(text)))


def _plan(rows: list[list[Any]]) -> str:
    return "\n".join(str(value) for row in rows for value in row)


def test_the_all_null_row_group_is_there(sources: dict[str, Path]) -> None:
    metadata = pq.ParquetFile(sources["jf_big"] / "part-0.parquet").metadata
    groups = [metadata.row_group(index) for index in range(metadata.num_row_groups)]
    nulls = [group.column(1).statistics.null_count for group in groups]
    assert [group.num_rows for group in groups] == [_GROUP, _GROUP]
    assert nulls == [0, _GROUP]


@pytest.mark.parametrize(("text", "expected"), _SET_CELLS, ids=_SET_IDS)
def test_set_operations_over_an_all_null_row_group_equal_spark_on_both_doors(
    spark: ReparkSession,
    native: Any,
    sources: dict[str, Path],
    text: str,
    expected: list[list[Any]],
) -> None:
    assert [_spark_door(spark, sources, text) for _ in range(_RUNS)] == [expected] * _RUNS
    assert [_native_door(native, sources, text) for _ in range(_RUNS)] == [expected] * _RUNS


@pytest.mark.parametrize(("text", "expected"), _JOIN_CELLS, ids=_JOIN_IDS)
def test_null_safe_joins_over_an_all_null_row_group_equal_spark_on_both_doors(
    spark: ReparkSession,
    native: Any,
    sources: dict[str, Path],
    text: str,
    expected: list[list[Any]],
) -> None:
    spark_text = text.format(eq="<=>")
    native_text = text.format(eq="IS NOT DISTINCT FROM")
    assert [_spark_door(spark, sources, spark_text) for _ in range(_RUNS)] == [expected] * _RUNS
    assert [_native_door(native, sources, native_text) for _ in range(_RUNS)] == [expected] * _RUNS


def test_frame_set_operations_and_null_safe_join_equal_spark(
    spark: ReparkSession, sources: dict[str, Path]
) -> None:
    big = spark.read.parquet(str(sources["jf_big"]))
    small = spark.read.parquet(str(sources["jf_small"]))
    assert _sorted_rows(big.select("i").intersect(small.select("k")).toArrow()) == [
        [None],
        [1],
        [2],
    ]
    assert small.select("k").subtract(big.select("i")).count() == 0
    assert small.select("k").exceptAll(big.select("i")).count() == 0
    assert big.join(small, big["i"].eqNullSafe(small["k"])).count() == 1020
    assert big.join(small, big["i"].eqNullSafe(small["k"]), "left_semi").count() == 520


def test_an_insert_of_an_intersect_stores_what_spark_stores(
    spark_with_warehouse: ReparkSession, sources: dict[str, Path]
) -> None:
    session = spark_with_warehouse
    for name, folder in sources.items():
        session.read.parquet(str(folder)).createOrReplaceTempView(name)
    session.sql("CREATE TABLE mem.ns.jf_stored (i BIGINT) USING iceberg")
    session.sql(
        "INSERT INTO mem.ns.jf_stored SELECT i FROM jf_big INTERSECT SELECT k FROM jf_small"
    )
    stored = session.sql("SELECT i FROM mem.ns.jf_stored").toArrow()
    assert _sorted_rows(stored) == [[None], [1], [2]]


def test_only_its_own_key_turns_the_join_dynamic_filter_on_on_both_doors(
    spark: ReparkSession, native: Any, sources: dict[str, Path]
) -> None:
    assert _DYNAMIC_FILTER not in _plan(_spark_door(spark, sources, _EXPLAIN))
    assert _DYNAMIC_FILTER not in _plan(_native_door(native, sources, _EXPLAIN))
    with pytest.raises(Exception, match=_JOIN_KEY):
        spark.conf.set(_UMBRELLA_KEY, "true")
    with pytest.raises(Exception, match=_JOIN_KEY):
        pa.table(native.sql(f"SET {_UMBRELLA_KEY} = true"))
    assert _DYNAMIC_FILTER not in _plan(_spark_door(spark, sources, _EXPLAIN))
    assert _DYNAMIC_FILTER not in _plan(_native_door(native, sources, _EXPLAIN))
    spark.conf.set(_JOIN_KEY, "true")
    pa.table(native.sql(f"SET {_JOIN_KEY} = true"))
    assert _DYNAMIC_FILTER in _plan(_spark_door(spark, sources, _EXPLAIN))
    assert _DYNAMIC_FILTER in _plan(_native_door(native, sources, _EXPLAIN))
