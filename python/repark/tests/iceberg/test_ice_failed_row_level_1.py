from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

MODES = ("copy-on-write", "merge-on-read")
LARGEST = "9" * 38
SOURCE = (
    f"SELECT 1 AS g, CAST({LARGEST} AS DECIMAL(38,0)) AS v UNION ALL "
    f"SELECT 1 AS g, CAST({LARGEST} AS DECIMAL(38,0)) AS v UNION ALL "
    "SELECT 7 AS g, CAST(3 AS DECIMAL(38,0)) AS v"
)
SUMS = "(SELECT g, sum(v) AS m FROM addends GROUP BY g) src"
UPDATE_ALL = (
    f"MERGE INTO {{table}} t USING {SUMS} ON t.g = src.g "
    "WHEN MATCHED THEN UPDATE SET s = src.m "
    "WHEN NOT MATCHED THEN INSERT (g, s) VALUES (src.g, src.m)"
)
INSERT_OVERFLOWS = (
    f"MERGE INTO {{table}} t USING {SUMS} ON t.g = src.g "
    "WHEN MATCHED THEN UPDATE SET s = t.s + 1 "
    "WHEN NOT MATCHED THEN INSERT (g, s) VALUES (src.g, src.m)"
)


@pytest.fixture
def spark(tmp_path: Path) -> Iterator[tuple[ReparkSession, Path]]:
    warehouse = tmp_path / "wh"
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-ice-failed-row-level-1")
        .config("spark.sql.catalog.fr", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.fr.type", "hadoop")
        .config("spark.sql.catalog.fr.warehouse", str(warehouse))
        .config("spark.sql.ansi.enabled", "true")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )
    session.sql("CREATE NAMESPACE fr.ns").collect()
    session.sql(SOURCE).createOrReplaceTempView("addends")
    yield session, warehouse
    session.stop()
    _reset_active_session_for_tests()


def files(folder: Path) -> dict[str, int]:
    return {str(path): path.stat().st_size for path in folder.rglob("*") if path.is_file()}


def rows(session: ReparkSession, table: str) -> list[Any]:
    return sorted((row.g, int(row.s)) for row in session.table(table).collect())


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("partitioned", [False, True], ids=["plain", "partitioned"])
@pytest.mark.parametrize("version", [2, 3], ids=["v2", "v3"])
@pytest.mark.parametrize(
    ("statement", "seed"),
    [(UPDATE_ALL, "(1, 0), (7, 0)"), (INSERT_OVERFLOWS, "(7, 0), (8, 0)")],
    ids=["update_overflows", "insert_overflows"],
)
def test_a_merge_that_overflows_leaves_no_file(
    spark: tuple[ReparkSession, Path],
    mode: str,
    partitioned: bool,
    version: int,
    statement: str,
    seed: str,
) -> None:
    session, warehouse = spark
    table = "fr.ns.t"
    session.sql(
        f"CREATE TABLE {table} (g INT, s DECIMAL(38,0)) USING iceberg "
        f"{'PARTITIONED BY (g) ' if partitioned else ''}"
        f"TBLPROPERTIES ('format-version'='{version}', 'write.merge.mode'='{mode}')"
    ).collect()
    session.sql(f"INSERT INTO {table} VALUES {seed}").collect()
    data = warehouse / "ns" / "t" / "data"
    listed, stored = files(data), rows(session, table)
    assert listed
    for _ in range(5):
        with pytest.raises(Exception, match="ARITHMETIC_OVERFLOW"):
            session.sql(statement.format(table=table)).collect()
        assert files(data) == listed
        assert rows(session, table) == stored
