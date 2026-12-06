from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
COLUMNS = "k INT, i INT, s STRING, grp INT"
ROWS = [
    "(1, 10, 'a', 1)",
    "(2, 20, 'b', 1)",
    "(3, 30, 'c', 2)",
    "(4, NULL, NULL, 2)",
    "(5, 50, 'e', 3)",
    "(6, 60, 'f', 3)",
    "(7, 70, 'g', NULL)",
    "(8, 20, 'b', 1)",
]
SOURCE_ROWS = [
    "(2, 20, 'b', 1)",
    "(3, 30, 'c', 2)",
    "(5, 50, 'e', 3)",
    "(9, NULL, NULL, 9)",
    "(99, 990, 'z', 9)",
]
KEYS = [1, 2, 3, 4, 5, 6, 7, 8]
LAYOUTS = {
    "cow-v2": ("copy-on-write", 2, False),
    "mor-v2-part": ("merge-on-read", 2, True),
    "cow-v3-part": ("copy-on-write", 3, True),
    "mor-v3": ("merge-on-read", 3, False),
}
FAMILIES = {
    "scalar_one": ("i = (SELECT max(i) FROM {src} WHERE k < 9)", [5]),
    "scalar_lt": ("i < (SELECT max(i) FROM {src} WHERE k < 9)", [1, 2, 3, 8]),
    "scalar_zero": ("i = (SELECT x.i FROM {src} AS x WHERE x.k = -1)", []),
    "scalar_corr": ("i = (SELECT max(x.i) FROM {src} AS x WHERE x.k = t.k)", [2, 3, 5]),
    "self_scalar": ("i = (SELECT max(i) FROM {t})", [7]),
    "self_in": ("i IN (SELECT i FROM {t} WHERE k > 4)", [2, 5, 6, 7, 8]),
    "values_in": ("i IN (SELECT x FROM (VALUES (20), (30)) AS v(x))", [2, 3, 8]),
    "and_plain": ("i IN (SELECT i FROM {src}) AND k > 2", [3, 5, 8]),
    "or_plain": ("i IN (SELECT i FROM {src}) OR k = 1", [1, 2, 3, 5, 8]),
    "not_wrap": ("NOT (i IN (SELECT i FROM {src} WHERE i IS NOT NULL))", [1, 6, 7]),
    "two_sub": (
        "i IN (SELECT i FROM {src}) AND k NOT IN (SELECT k FROM {src} WHERE k > 4)",
        [2, 3, 8],
    ),
    "case_scalar": ("i = CASE WHEN k > 2 THEN (SELECT max(i) FROM {src} WHERE k < 9) END", [5]),
    "order_limit": ("i = (SELECT i FROM {src} ORDER BY i LIMIT 1)", []),
    "notin_null": ("i NOT IN (SELECT i FROM {src})", []),
    "notin_nonull": ("i NOT IN (SELECT i FROM {src} WHERE i IS NOT NULL)", [1, 6, 7]),
    "notin_empty": ("i NOT IN (SELECT i FROM {src} WHERE k < 0)", [1, 2, 3, 4, 5, 6, 7, 8]),
    "in_corr": ("i IN (SELECT x.i FROM {src} AS x WHERE x.k = t.k)", [2, 3, 5]),
    "exists_corr": ("EXISTS (SELECT 1 FROM {src} AS x WHERE x.i = t.i)", [2, 3, 5, 8]),
    "notexists_corr": ("NOT EXISTS (SELECT 1 FROM {src} AS x WHERE x.i = t.i)", [1, 4, 6, 7]),
    "exists_uncorr": ("EXISTS (SELECT 1 FROM {src} WHERE k = 99)", [1, 2, 3, 4, 5, 6, 7, 8]),
    "notexists_uncorr": ("NOT EXISTS (SELECT 1 FROM {src} WHERE k < 0)", [1, 2, 3, 4, 5, 6, 7, 8]),
    "in_tab": ("i IN (SELECT i FROM {src})", [2, 3, 5, 8]),
    "c_in_lit": ("i IN (20, 30)", [2, 3, 8]),
    "c_and": ("i = 20 AND k > 2", [8]),
}
REFUSED = {
    "scalar_many": (
        "i = (SELECT x.i FROM {src} AS x WHERE x.k < 9)",
        "SCALAR_SUBQUERY_TOO_MANY_ROWS",
    ),
    "exists_aggregate": (
        "k > 0 AND EXISTS (SELECT max(x.i) FROM {src} AS x WHERE x.k = t.k)",
        "subquery predicates are silently mis-executed",
    ),
    "scalar_corr_neq": (
        "i = (SELECT max(x.i) FROM {src} AS x WHERE x.k < t.k)",
        "subquery predicates are silently mis-executed",
    ),
    "a2_typed_literal": ("s IN (SELECT 'b')", "subquery predicates are silently mis-executed"),
    "a3_rand": (
        "i IN (SELECT i FROM {src} WHERE rand() >= 0) OR k = 1",
        "subquery predicates are silently mis-executed",
    ),
    "a4_alias_full_name": (
        "k > 0 AND EXISTS (SELECT 1 FROM {src} AS x WHERE x.k = {t}.k)",
        "subquery predicates are silently mis-executed",
    ),
}
DECLINED = {
    "a1_notin_or": "i NOT IN (SELECT i FROM {src}) OR k = 1",
    "case_in": "CASE WHEN k > 2 THEN i IN (SELECT i FROM {src}) ELSE false END",
}
STATEMENTS = {
    "delete": "DELETE FROM {t} AS t WHERE {p}",
    "update": "UPDATE {t} AS t SET s = 'zz' WHERE {p}",
}
SOURCE = "ice.ns.src"


@pytest.fixture(params=["true", "false"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-dml-subquery-identity-1")
        .config("spark.sql.ansi.enabled", request.param)
        .config("spark.sql.session.timeZone", "UTC")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    session.sql(f"CREATE TABLE {SOURCE} ({COLUMNS}) USING iceberg").collect()
    session.sql(f"INSERT INTO {SOURCE} VALUES {', '.join(SOURCE_ROWS)}").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def seeded(spark: Any, layout: str) -> str:
    mode, version, partitioned = LAYOUTS[layout]
    name = f"ice.ns.t{next(COUNTER)}"
    spark.sql(
        f"CREATE TABLE {name} ({COLUMNS}) USING iceberg"
        + (" PARTITIONED BY (grp)" if partitioned else "")
        + f" TBLPROPERTIES ('format-version' = '{version}', 'write.delete.mode' = '{mode}', "
        f"'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}')"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES {', '.join(ROWS)}").collect()
    return name


def statement_text(statement: str, name: str, predicate: str) -> str:
    return STATEMENTS[statement].format(t=name, p=predicate.format(t=name, src=SOURCE))


def state(spark: Any, name: str) -> tuple[list[int], list[int]]:
    keys = sorted(int(row[0]) for row in spark.sql(f"SELECT k FROM {name}").collect())
    updated = spark.sql(f"SELECT k FROM {name} WHERE s = 'zz'").collect()
    return keys, sorted(int(row[0]) for row in updated)


def answer(spark: Any, statement: str, layout: str, predicate: str) -> list[int]:
    name = seeded(spark, layout)
    spark.sql(statement_text(statement, name, predicate)).collect()
    keys, updated = state(spark, name)
    if statement == "delete":
        return keys
    assert keys == KEYS
    return updated


def expected(statement: str, matched: list[int]) -> list[int]:
    if statement == "delete":
        return [key for key in KEYS if key not in matched]
    return matched


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("statement", sorted(STATEMENTS))
def test_subquery_predicates_write_as_spark(spark: Any, statement: str, layout: str) -> None:
    wrong = {
        family: got
        for family, (predicate, matched) in FAMILIES.items()
        if (got := answer(spark, statement, layout, predicate)) != expected(statement, matched)
    }
    assert wrong == {}


@pytest.mark.parametrize("statement", sorted(STATEMENTS))
@pytest.mark.parametrize("family", sorted(REFUSED))
def test_refusals_spark_shares_write_nothing(spark: Any, family: str, statement: str) -> None:
    predicate, needle = REFUSED[family]
    name = seeded(spark, "cow-v2")
    with pytest.raises(Exception, match=needle):
        spark.sql(statement_text(statement, name, predicate)).collect()
    assert state(spark, name) == (KEYS, [])


@pytest.mark.parametrize("statement", sorted(STATEMENTS))
@pytest.mark.parametrize("family", sorted(DECLINED))
def test_declined_in_seats_keep_the_g3e8_refusal(spark: Any, family: str, statement: str) -> None:
    name = seeded(spark, "cow-v2")
    with pytest.raises(Exception, match="subquery predicates are silently mis-executed"):
        spark.sql(statement_text(statement, name, DECLINED[family])).collect()
    assert state(spark, name) == (KEYS, [])
