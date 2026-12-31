from __future__ import annotations

from collections.abc import Iterator

import pytest

import repark
from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

GROUPS = 40
ROWS = ", ".join(
    f"({group}, {'CAST(NULL AS INT)' if group % 4 == 0 else group * 10 + row})"
    for group in range(GROUPS)
    for row in range(3)
)
SOURCE = f"(VALUES {ROWS}) AS t(k, i)"
NATIVE_CELLS: dict[str, tuple[str, str, bool, bool, int, int]] = {
    "min asc nulls first, limit 4": ("min", "ASC NULLS FIRST", False, True, 4, 0),
    "max desc nulls last, limit 35": ("max", "DESC NULLS LAST", True, False, 35, 0),
    "min asc at the door's default, limit 35": ("min", "ASC", False, False, 35, 0),
    "max desc at the door's default, limit 4": ("max", "DESC", True, True, 4, 0),
    "min desc nulls last, limit 3 offset 29": ("min", "DESC NULLS LAST", True, False, 3, 29),
}
WITHOUT_NULLS = "(SELECT id % 400 AS k, id AS i FROM range(1000)) AS q"
LIMITED_CELLS: dict[str, tuple[str, str]] = {
    "max of a bigint": ("max(i)", "DESC"),
    "min of a bigint": ("min(i)", "ASC"),
    "max of a string": ("max(CAST(i AS STRING))", "DESC"),
    "min of a string": ("min(CAST(i AS STRING))", "ASC"),
}
PLAN_QUERIES: list[str] = [
    f"SELECT k, min(i) AS m FROM {SOURCE} GROUP BY k ORDER BY m LIMIT 4",
    f"SELECT k, max(i) AS m FROM {SOURCE} GROUP BY k ORDER BY m DESC LIMIT 4",
    f"SELECT k, max(CAST(i AS STRING)) AS m FROM {SOURCE} GROUP BY k ORDER BY m DESC LIMIT 4",
    f"SELECT k, min(CAST(i AS BIGINT)) AS m FROM {SOURCE} GROUP BY k ORDER BY m LIMIT 4",
]


def _sql_answer(
    kind: str, descending: bool, nulls_first: bool, start: int, count: int
) -> list[int | None]:
    values = sorted(
        (group * 10 + (2 if kind == "max" else 0) for group in range(GROUPS) if group % 4),
        reverse=descending,
    )
    nulls: list[int | None] = [None] * len(range(0, GROUPS, 4))
    ordered: list[int | None] = [*nulls, *values] if nulls_first else [*values, *nulls]
    return ordered[start : start + count]


@pytest.fixture
def spark() -> Iterator[ReparkSession]:
    _reset_active_session_for_tests()
    session = ReparkSession.builder.appName("limited-min-max-aggregation-1").getOrCreate()
    try:
        yield session
    finally:
        session.stop()
        _reset_active_session_for_tests()


@pytest.mark.parametrize("name", list(NATIVE_CELLS))
def test_by_sql_alone_without_an_oracle_a_native_limited_min_or_max_keeps_its_null_groups(
    name: str,
) -> None:
    kind, order, descending, nulls_first, limit, offset = NATIVE_CELLS[name]
    query = (
        f"SELECT k, {kind}(i) AS m FROM {SOURCE} GROUP BY k "
        f"ORDER BY m {order} LIMIT {limit} OFFSET {offset}"
    )
    found = repark.sql(query).to_arrow().column("m").to_pylist()
    assert found == _sql_answer(kind, descending, nulls_first, offset, limit), (name, found)


@pytest.mark.parametrize("query", PLAN_QUERIES)
@pytest.mark.parametrize("door", ["native", "spark"])
def test_no_aggregation_of_either_door_carries_a_limit_for_min_or_max(
    spark: ReparkSession, door: str, query: str
) -> None:
    if door == "native":
        plan = str(repark.sql(f"EXPLAIN {query}").to_arrow().to_pylist())
    else:
        plan = "\n".join(str(row[-1]) for row in spark.sql(f"EXPLAIN {query}").collect())
    assert "AggregateExec" in plan, plan
    assert "lim=[" not in plan, plan


@pytest.mark.parametrize("name", list(LIMITED_CELLS))
@pytest.mark.parametrize("door", ["native", "spark"])
def test_a_top_n_by_min_or_max_over_a_column_without_nulls_keeps_its_limit_on_either_door(
    spark: ReparkSession, door: str, name: str
) -> None:
    aggregate, order = LIMITED_CELLS[name]
    ordered = f"SELECT k, {aggregate} AS m FROM {WITHOUT_NULLS} GROUP BY k ORDER BY m {order}"
    query = f"{ordered} LIMIT 7"
    if door == "native":
        plan = str(repark.sql(f"EXPLAIN {query}").to_arrow().to_pylist())
        found = repark.sql(query).to_arrow().to_pylist()
        whole = repark.sql(ordered).to_arrow().to_pylist()
    else:
        plan = "\n".join(str(row[-1]) for row in spark.sql(f"EXPLAIN {query}").collect())
        found = [row.asDict() for row in spark.sql(query).collect()]
        whole = [row.asDict() for row in spark.sql(ordered).collect()]
    assert "lim=[7]" in plan, plan
    assert found == whole[:7], (found, whole[:7])
