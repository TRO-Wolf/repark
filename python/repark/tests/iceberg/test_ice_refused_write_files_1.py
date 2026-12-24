from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import repark
from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark.session import _reset_active_session_for_tests

TABLE = "lc.ns.t"
SPARK = {
    "insert": f"INSERT INTO {TABLE} VALUES (9, 'z')",
    "insert_overwrite": f"INSERT OVERWRITE {TABLE} VALUES (8, 'y')",
    "delete_whole_file": f"DELETE FROM {TABLE} WHERE id = 3",
    "delete_rewrite": f"DELETE FROM {TABLE} WHERE id = 1",
    "update": f"UPDATE {TABLE} SET note = 'u' WHERE id = 1",
    "merge": (
        f"MERGE INTO {TABLE} AS t USING (SELECT 1 AS id, 'm' AS note) AS s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET note = s.note WHEN NOT MATCHED THEN INSERT *"
    ),
    "replace": f"CREATE OR REPLACE TABLE {TABLE} (id BIGINT, other STRING) USING iceberg",
    "replace_with_rows": (
        f"CREATE OR REPLACE TABLE {TABLE} USING iceberg AS "
        "SELECT id, note FROM VALUES (7, 'x') AS v(id, note)"
    ),
    "alter": f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('probe' = 'set')",
}
NATIVE = {
    "insert": f"INSERT INTO {TABLE} VALUES (9, 'z')",
    "insert_overwrite": f"INSERT OVERWRITE {TABLE} VALUES (8, 'y')",
    "delete_whole_file": f"DELETE FROM {TABLE} WHERE id = 3",
    "delete_rewrite": f"DELETE FROM {TABLE} WHERE id = 1",
    "update": f"UPDATE {TABLE} SET note = 'u' WHERE id = 1",
}


def catalog_settings(warehouse: Path) -> dict[str, str]:
    return {
        "spark.sql.catalog.lc": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lc.type": "hadoop",
        "spark.sql.catalog.lc.warehouse": str(warehouse),
    }


@pytest.fixture
def warehouse(tmp_path: Path) -> Iterator[Path]:
    _reset_active_session_for_tests()
    yield tmp_path / "wh"
    _reset_active_session_for_tests()


def spark_session(warehouse: Path) -> ReparkSession:
    builder = ReparkSession.builder.appName("test-ice-refused-write-files-1")
    for key, value in catalog_settings(warehouse).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def damaged_table(warehouse: Path) -> ReparkSession:
    spark = spark_session(warehouse)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lc.ns").collect()
    spark.sql(f"CREATE TABLE {TABLE} (id BIGINT, note STRING) USING iceberg").collect()
    for rows in ["(1, 'a'), (2, 'b')", "(3, 'c')", "(4, 'd')", "(5, 'e')"]:
        spark.sql(f"INSERT INTO {TABLE} VALUES {rows}").collect()
    metadata = warehouse / "ns" / "t" / "metadata"
    (metadata / "v4.metadata.json").unlink()
    (metadata / "version-hint.text").write_text("3")
    return spark


def files(warehouse: Path) -> set[str]:
    return {str(path.relative_to(warehouse)) for path in warehouse.rglob("*") if path.is_file()}


def rows(spark: ReparkSession) -> list[tuple[int, str]]:
    return sorted((row.id, row.note) for row in spark.table(TABLE).collect())


def refused_leaves_no_file(warehouse: Path, run: Callable[[], Any]) -> None:
    spark = spark_session(warehouse)
    before = (files(warehouse), rows(spark))
    with pytest.raises(Exception, match="this commit would be lost"):
        run()
    assert (files(warehouse), rows(spark)) == before
    assert before[1] == [(1, "a"), (2, "b"), (3, "c")]


@pytest.mark.parametrize("kind", SPARK)
def test_a_spark_statement_refused_for_a_version_gap_leaves_no_file(
    warehouse: Path, kind: str
) -> None:
    spark = damaged_table(warehouse)
    refused_leaves_no_file(warehouse, lambda: spark.sql(SPARK[kind]).collect())


@pytest.mark.parametrize("kind", NATIVE)
def test_a_native_statement_refused_for_a_version_gap_leaves_no_file(
    warehouse: Path, kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    damaged_table(warehouse)
    native = PyReparkSession.native(config=catalog_settings(warehouse))
    monkeypatch.setattr(repark, "_ANSI_NATIVE", native)
    refused_leaves_no_file(warehouse, lambda: repark.sql(NATIVE[kind]).collect())
