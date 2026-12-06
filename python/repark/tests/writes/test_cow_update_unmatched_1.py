from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
DEC = ("10.5000000000", "0.1234567899", "9999999999999999999999999999.9876543219")
HIGH = (
    "1.000000000000000000000000000000",
    "0.123456789012345678901234567899",
    "12345678.123456789012345678901234567891",
)
DATE_SRC = "DATE '2026-02-02'"
FAMILIES = {
    "add": ("DECIMAL(38,10)", "INT", "42", DEC, "c + 1", "11.5000000000"),
    "mul": ("DECIMAL(38,10)", "INT", "42", DEC, "c * 2", "21.0000000000"),
    "ceil": ("DECIMAL(38,10)", "INT", "42", DEC, "ceil(c)", "11.0000000000"),
    "deccol": ("DECIMAL(38,10)", "DECIMAL(38,2)", "1.25", DEC, "src", "1.2500000000"),
    "inthigh": ("DECIMAL(38,30)", "INT", "42", HIGH, "src", "42.000000000000000000000000000000"),
    "strdate": (
        "STRING",
        "DATE",
        DATE_SRC,
        ("old", "2026-01-05 12:34:56", "2026-1-5"),
        "src",
        "2026-02-02",
    ),
}
REFUSED_ON_MAIN = {
    "strbool": ("STRING", "BOOLEAN", "true", ("old", "007", "1.50"), "src", "true"),
    "strdatetext": (
        "STRING",
        "DATE",
        DATE_SRC,
        ("old", "hello", "2026-01-05 12:34:56"),
        "src",
        "2026-02-02",
    ),
    "castdec0": ("DECIMAL(38,10)", "INT", "42", DEC, "CAST(5 AS DECIMAL(38,0))", "5.0000000000"),
}
STATEMENTS = {
    "update": "UPDATE {t} SET c = {e} WHERE id = 1",
    "merge": "MERGE INTO {t} AS t USING (SELECT 1 AS k) AS s ON t.id = s.k "
    "WHEN MATCHED THEN UPDATE SET c = {e}",
}
TARGETS = list(itertools.product(("2", "3"), ("file", "part"), ("true", "false")))
SHORT = list(itertools.product(("2", "3"), ("file",), ("true", "false")))


@pytest.fixture
def spark(tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-cow-update-unmatched-1")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def literal(value: str, dtype: str) -> str:
    return f"'{value}'" if dtype == "STRING" else f"CAST('{value}' AS {dtype})"


def seeded(spark: Any, family: tuple[Any, ...], fmt: str, layout: str, mode: str) -> str:
    target, source, src, seeds, _, _ = family
    name = f"ice.ns.t{next(COUNTER)}"
    spark.sql(
        f"CREATE TABLE {name} (id INT, p INT, c {target}, src {source}) USING iceberg"
        f"{' PARTITIONED BY (p)' if layout == 'part' else ''} TBLPROPERTIES ("
        f"'format-version' = '{fmt}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}', 'write.delete.mode' = '{mode}')"
    ).collect()
    first = ", ".join(
        f"({index}, 1, {literal(seed, target)}, {src})" for index, seed in enumerate(seeds, start=1)
    )
    other = "2" if layout == "part" else "1"
    second = ", ".join(
        f"({index}, {other}, {literal(seed, target)}, {src})"
        for index, seed in ((4, seeds[1]), (5, seeds[2]))
    )
    spark.sql(f"INSERT INTO {name} VALUES {first}").collect()
    spark.sql(f"INSERT INTO {name} VALUES {second}").collect()
    return name


def spark_rows(family: tuple[Any, ...]) -> list[tuple[int, str]]:
    seeds, new = family[3], family[5]
    return [(1, new), (2, seeds[1]), (3, seeds[2]), (4, seeds[1]), (5, seeds[2])]


def written(
    spark: Any, family: tuple[Any, ...], cell: tuple[str, ...], mode: str, verb: str
) -> Any:
    fmt, layout, ansi = cell
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    name = seeded(spark, family, fmt, layout, mode)
    try:
        spark.sql(STATEMENTS[verb].format(t=name, e=family[4])).collect()
    except Exception as error:
        return f"refused: {str(error)[:160]}"
    arrow = spark.sql(f"SELECT id, c FROM {name} ORDER BY id").to_arrow()
    return [
        (int(key), str(value))
        for key, value in zip(arrow.column(0).to_pylist(), arrow.column(1).to_pylist(), strict=True)
    ]


def wrong_cells(
    spark: Any, family: tuple[Any, ...], cells: list[tuple[str, ...]], mode: str, verb: str
) -> dict[str, Any]:
    want = spark_rows(family)
    return {
        "/".join(cell): got
        for cell in cells
        if (got := written(spark, family, cell, mode, verb)) != want
    }


@pytest.mark.parametrize("name", sorted(FAMILIES))
def test_a_copy_on_write_update_keeps_the_unselected_rows_of_the_file_as_spark(
    spark: Any, name: str
) -> None:
    assert wrong_cells(spark, FAMILIES[name], TARGETS, "copy-on-write", "update") == {}


@pytest.mark.parametrize("name", sorted(REFUSED_ON_MAIN))
def test_a_set_main_refused_stores_spark_value_and_keeps_the_unselected_rows(
    spark: Any, name: str
) -> None:
    assert wrong_cells(spark, REFUSED_ON_MAIN[name], SHORT, "copy-on-write", "update") == {}


@pytest.mark.parametrize("name", sorted(FAMILIES))
def test_the_merge_on_read_update_control_writes_as_spark(spark: Any, name: str) -> None:
    assert wrong_cells(spark, FAMILIES[name], SHORT, "merge-on-read", "update") == {}


@pytest.mark.parametrize("name", sorted(FAMILIES))
def test_the_copy_on_write_merge_control_writes_as_spark(spark: Any, name: str) -> None:
    assert wrong_cells(spark, FAMILIES[name], SHORT, "copy-on-write", "merge") == {}
