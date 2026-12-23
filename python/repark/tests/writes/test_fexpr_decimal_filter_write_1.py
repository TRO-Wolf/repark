from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from _live_parity import (
    LIVE,
    LIVE_SKIP_REASON,
    build_spark_iceberg_engine,
    spark_session_conf,
)

from repark import ReparkSession
from repark import functions as sf
from repark.spark.session import _reset_active_session_for_tests

CATALOGS = {"true": "fexpron", "false": "fexproff"}
COLUMNS = {
    "decimal": ("CAST(0.30 AS DECIMAL(10,2))", "decimal(10,2)", Decimal("0.30")),
    "double": ("CAST(0.3 AS DOUBLE)", "double", 0.3),
}


def build(warehouse: Path, mode: str) -> ReparkSession:
    _reset_active_session_for_tests()
    catalog = CATALOGS[mode]
    return (
        ReparkSession.builder.appName("test-fexpr-decimal-filter-write-1")
        .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog}.warehouse", str(warehouse))
        .config("spark.sql.ansi.enabled", mode)
        .getOrCreate()
    )


def write_tables(warehouse: Path, mode: str) -> None:
    session = build(warehouse, mode)
    catalog = CATALOGS[mode]
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.ns").collect()
    for label, (column, _, _) in COLUMNS.items():
        source = session.sql(f"SELECT 1 AS id, {column} AS d UNION ALL SELECT 2, NULL")
        kept = source.filter(sf.expr("d = 0.1 + 0.2"))
        kept.writeTo(f"{catalog}.ns.{label}").using("iceberg").create()
        kept.writeTo(f"{catalog}.ns.{label}").append()
        scaled = kept.select("id", sf.expr("d * 1.1").alias("d"))
        scaled.writeTo(f"{catalog}.ns.{label}_scaled").using("iceberg").create()
    session.stop()


def stored(session: Any, mode: str, label: str) -> tuple[str, list[tuple[Any, ...]]]:
    frame = session.table(f"{CATALOGS[mode]}.ns.{label}")
    return frame.schema["d"].dataType.simpleString(), [tuple(row) for row in frame.collect()]


def assert_as_spark(session: Any, mode: str) -> None:
    for label, (_, data_type, value) in COLUMNS.items():
        assert stored(session, mode, label) == (data_type, [(1, value), (1, value)])
    assert stored(session, mode, "decimal_scaled") == ("decimal(13,3)", [(1, Decimal("0.330"))])
    assert stored(session, mode, "double_scaled") == ("double", [(1, 0.33)])


@pytest.mark.parametrize("mode", ["true", "false"])
def test_a_filtered_write_stores_the_rows_spark_keeps(tmp_path: Path, mode: str) -> None:
    write_tables(tmp_path / "wh", mode)
    session = build(tmp_path / "wh", mode)
    assert_as_spark(session, mode)
    table = f"{CATALOGS[mode]}.ns.decimal.snapshots"
    snapshots = session.sql(f"SELECT operation FROM {table}").collect()
    assert [row[0] for row in snapshots] == ["append", "append"]
    session.stop()
    _reset_active_session_for_tests()


@pytest.mark.skipif(not LIVE, reason=LIVE_SKIP_REASON)
@pytest.mark.parametrize("mode", ["true", "false"])
def test_spark_reads_the_filtered_write_with_the_same_rows(tmp_path: Path, mode: str) -> None:
    write_tables(tmp_path / "wh", mode)
    _reset_active_session_for_tests()
    engine = build_spark_iceberg_engine(tmp_path / "wh", catalog=CATALOGS[mode])
    with spark_session_conf(engine, (("spark.sql.ansi.enabled", mode),)):
        assert_as_spark(engine.session, mode)
        for column, _, _ in COLUMNS.values():
            source = engine.session.sql(f"SELECT 1 AS id, {column} AS d")
            assert source.filter(engine.functions.expr("d = 0.1 + 0.2")).count() == 1
