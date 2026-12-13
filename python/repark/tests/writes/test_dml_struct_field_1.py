from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
COLUMNS = (
    "k INT, g INT, s STRING, v INT, st STRUCT<a: INT, b: STRUCT<c: INT>, n: STRING>, "
    "m MAP<STRING, INT>"
)
ROWS = [
    "(1, 1, 'r1', 1, named_struct('a', 1, 'b', named_struct('c', 1), 'n', 'x'), map('k', 1))",
    "(2, 0, 'r2', 2, named_struct('a', 2, 'b', named_struct('c', 2), 'n', 'y'), map('k', 2))",
    "(3, 1, 'r3', 3, named_struct('a', 3, 'b', named_struct('c', 3), 'n', 'z'), map('k', 3))",
    "(4, 0, 'r4', CAST(NULL AS INT), named_struct('a', CAST(NULL AS INT), "
    "'b', named_struct('c', CAST(NULL AS INT)), 'n', 'w'), map('k', CAST(NULL AS INT)))",
    "(5, 1, 'r5', CAST(NULL AS INT), NULL, NULL)",
    "(6, 0, 'r6', 5, named_struct('a', 5, 'b', CAST(NULL AS STRUCT<c: INT>), 'n', 'v'), "
    "map('k', 5))",
    "(7, 1, 'r7', -4, named_struct('a', -4, 'b', named_struct('c', -4), 'n', 'u'), map('k', -4))",
]
KEYS = [1, 2, 3, 4, 5, 6, 7]
LAYOUTS = {
    "cow-v2": ("copy-on-write", 2),
    "mor-v2": ("merge-on-read", 2),
    "cow-v3": ("copy-on-write", 3),
    "mor-v3": ("merge-on-read", 3),
}
STRUCT = {
    "between": ("st.a BETWEEN 1 AND 3", [1, 2, 3]),
    "notbetween": ("st.a NOT BETWEEN 1 AND 3", [6, 7]),
    "in": ("st.a IN (1, 3)", [1, 3]),
    "isnull": ("st.a IS NULL", [4, 5]),
    "isnotnull": ("st.a IS NOT NULL", [1, 2, 3, 6, 7]),
    "case": ("CASE WHEN st.a > 1 THEN true ELSE false END", [2, 3, 6]),
    "case_noelse": ("CASE WHEN st.a > 1 THEN true END", [2, 3, 6]),
    "if": ("IF(st.a > 1, true, false)", [2, 3, 6]),
    "nested_bnull": ("st.b IS NULL", [5, 6]),
    "map": ("m['k'] > 1", [2, 3, 6]),
    "map_missing": ("m['zz'] IS NULL", KEYS),
}
SCALAR = {
    name: (text.replace("st.a", "v"), matched)
    for name, (text, matched) in STRUCT.items()
    if "st.a" in text
}
SOURCE = "SELECT * FROM VALUES (1), (2), (3), (4), (5), (6), (7) AS src0(sk)"
STATEMENTS = {
    "select": "SELECT k FROM {t} WHERE {p}",
    "delete": "DELETE FROM {t} WHERE {p}",
    "update": "UPDATE {t} SET s = 'zz' WHERE {p}",
    "merge_update": "MERGE INTO {t} t USING (" + SOURCE + ") src ON t.k = src.sk "
    "WHEN MATCHED AND {p} THEN UPDATE SET s = 'zz'",
    "merge_delete": "MERGE INTO {t} t USING (" + SOURCE + ") src ON t.k = src.sk "
    "WHEN MATCHED AND {p} THEN DELETE",
}


@pytest.fixture(params=["true", "false"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-dml-struct-field-1")
        .config("spark.sql.ansi.enabled", request.param)
        .config("spark.sql.session.timeZone", "UTC")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def seeded(spark: Any, layout: str) -> str:
    mode, version = LAYOUTS[layout]
    name = f"ice.ns.t{next(COUNTER)}"
    spark.sql(
        f"CREATE TABLE {name} ({COLUMNS}) USING iceberg TBLPROPERTIES ("
        f"'format-version' = '{version}', 'write.delete.mode' = '{mode}', "
        f"'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}')"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES {', '.join(ROWS)}").collect()
    return name


def answer(spark: Any, statement: str, layout: str, predicate: str) -> list[int]:
    name = seeded(spark, layout)
    rows = spark.sql(STATEMENTS[statement].format(t=name, p=predicate)).collect()
    if statement == "select":
        return sorted(int(row[0]) for row in rows)
    if statement in ("delete", "merge_delete"):
        return sorted(int(row[0]) for row in spark.sql(f"SELECT k FROM {name}").collect())
    updated = spark.sql(f"SELECT k FROM {name} WHERE s = 'zz'").collect()
    kept = spark.sql(f"SELECT k FROM {name} WHERE s = concat('r', CAST(k AS STRING))").collect()
    assert len(updated) + len(kept) == len(KEYS)
    return sorted(int(row[0]) for row in updated)


def expected(statement: str, matched: list[int]) -> list[int]:
    if statement in ("delete", "merge_delete"):
        return [key for key in KEYS if key not in matched]
    return matched


def wrong(
    spark: Any, statement: str, layout: str, family: dict[str, tuple[str, list[int]]]
) -> dict[str, list[int]]:
    return {
        name: got
        for name, (text, matched) in family.items()
        if (got := answer(spark, statement, layout, text)) != expected(statement, matched)
    }


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("statement", ["delete", "update"])
def test_struct_field_and_map_predicates_write_as_spark(
    spark: Any, statement: str, layout: str
) -> None:
    assert wrong(spark, statement, layout, STRUCT) == {}


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
@pytest.mark.parametrize("statement", ["delete", "update"])
def test_the_scalar_twins_still_write_as_spark(spark: Any, statement: str, layout: str) -> None:
    assert wrong(spark, statement, layout, SCALAR) == {}


@pytest.mark.parametrize("layout", ["cow-v2", "mor-v3"])
@pytest.mark.parametrize("statement", ["select", "merge_update", "merge_delete"])
def test_select_and_merge_controls_do_not_move(spark: Any, statement: str, layout: str) -> None:
    assert wrong(spark, statement, layout, STRUCT) == {}
