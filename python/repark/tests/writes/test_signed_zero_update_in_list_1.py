from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
MODES = {"cow": "copy-on-write", "mor": "merge-on-read"}
PAIRS = [
    ("-0.0", "0.0"),
    ("0.0", "-0.0"),
    ("NaN", "-NaN"),
    ("1.5", "1.5"),
    ("1.5", "-1.0"),
    (None, "0.0"),
    ("-0.0", None),
]
PREDICATES = {
    f"{name}{tag}": template.format(x=x, y=y)
    for x, y, tag in (("v", "w", ""), ("w", "v", "_swapped"))
    for name, template in (
        ("in1", "{x} IN ({y})"),
        ("in_lit_after", "{x} IN ({y}, 5.0D)"),
        ("in_lit_before", "{x} IN (5.0D, {y})"),
        ("not_not_in", "NOT ({x} NOT IN ({y}))"),
    )
}
STATEMENTS = {
    "delete": "DELETE FROM {t} WHERE {p}",
    "update": "UPDATE {t} SET id = id + 100 WHERE {p}",
}
SPARK = {
    "delete": [5, 6, 7],
    "update": [5, 6, 7, 101, 102, 103, 104],
    "select": [1, 2, 3, 4],
}
QUIRK_MAIN = [3]
QUIRK_SPARK = [2, 3]


@pytest.fixture(params=["true", "false"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-signed-zero-update-in-list-1")
        .config("spark.sql.ansi.enabled", request.param)
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def value(text: str | None, dtype: str) -> str:
    if text is None:
        return f"CAST(NULL AS {dtype})"
    if text == "-NaN":
        return f"-CAST('NaN' AS {dtype})"
    return f"CAST('{text}' AS {dtype})"


def table(spark: Any, dtype: str, mode: str, partitioned: bool = False) -> str:
    name = f"ice.ns.t{next(COUNTER)}"
    write = MODES[mode]
    spark.sql(
        f"CREATE TABLE {name} (id INT, v {dtype}, w {dtype}) USING iceberg"
        f"{' PARTITIONED BY (v)' if partitioned else ''} TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{write}', 'write.update.mode' = '{write}', "
        f"'write.merge.mode' = '{write}')"
    ).collect()
    return name


def seeded(spark: Any, dtype: str, mode: str) -> str:
    name = table(spark, dtype, mode)
    rows = ", ".join(
        f"({index}, {value(v, dtype)}, {value(w, dtype)})"
        for index, (v, w) in enumerate(PAIRS, start=1)
    )
    spark.sql(f"INSERT INTO {name} VALUES {rows}").collect()
    return name


def ids(spark: Any, sql: str) -> list[int]:
    return sorted(int(row[0]) for row in spark.sql(sql).collect())


def written(spark: Any, dtype: str, mode: str, statement: str, predicate: str) -> list[int]:
    name = seeded(spark, dtype, mode)
    spark.sql(STATEMENTS[statement].format(t=name, p=predicate)).collect()
    return ids(spark, f"SELECT id FROM {name}")


@pytest.mark.parametrize("statement", sorted(STATEMENTS))
@pytest.mark.parametrize("mode", sorted(MODES))
@pytest.mark.parametrize("dtype", ["DOUBLE", "FLOAT"])
def test_every_in_list_form_writes_the_zero_and_nan_pairs_as_spark(
    spark: Any, dtype: str, mode: str, statement: str
) -> None:
    wrong = {
        name: got
        for name, predicate in PREDICATES.items()
        if (got := written(spark, dtype, mode, statement, predicate)) != SPARK[statement]
    }
    assert wrong == {}


@pytest.mark.parametrize("statement", sorted(STATEMENTS))
@pytest.mark.parametrize("mode", sorted(MODES))
@pytest.mark.parametrize("dtype", ["DOUBLE", "FLOAT"])
def test_the_equality_control_writes_as_spark(
    spark: Any, dtype: str, mode: str, statement: str
) -> None:
    assert written(spark, dtype, mode, statement, "v = w") == SPARK[statement]


@pytest.mark.parametrize("predicate", ["v IN (w)", "v = w"])
@pytest.mark.parametrize("dtype", ["DOUBLE", "FLOAT"])
def test_the_select_control_reads_as_spark(spark: Any, dtype: str, predicate: str) -> None:
    name = seeded(spark, dtype, "cow")
    assert ids(spark, f"SELECT id FROM {name} WHERE {predicate}") == SPARK["select"]


@pytest.mark.parametrize("mode", sorted(MODES))
def test_a_negative_zero_literal_on_a_partition_keeps_mains_match_not_sparks_pruning(
    spark: Any, mode: str
) -> None:
    name = table(spark, "DOUBLE", mode, partitioned=True)
    spark.sql(
        f"INSERT INTO {name} VALUES (1, CAST('-0.0' AS DOUBLE), 1.0), "
        f"(2, CAST('0.0' AS DOUBLE), 2.0), (3, 1.5, 3.0)"
    ).collect()
    spark.sql(f"DELETE FROM {name} WHERE v IN (-0.0D)").collect()
    got = ids(spark, f"SELECT id FROM {name}")
    assert got == QUIRK_MAIN
    assert got != QUIRK_SPARK
