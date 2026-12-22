from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession

FILES = 6
ROWS = 100
TABLE = "rowlevel.ns.t"
MODES = {"cow": "copy-on-write", "mor": "merge-on-read"}
UPSERT = (
    f"MERGE INTO {TABLE} t USING rowlevel.ns.changes s ON t.id = s.id "
    "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"
)
STATEMENTS = {
    "delete": f"DELETE FROM {TABLE} WHERE id % 10 = 3",
    "delete-in-list": f"DELETE FROM {TABLE} WHERE id % 10 IN (3, 33)",
    "update": f"UPDATE {TABLE} SET v = 'new' WHERE id % 10 = 3",
    "update-between": f"UPDATE {TABLE} SET v = 'new' WHERE id % 10 BETWEEN 3 AND 3",
    "merge": UPSERT,
}


@pytest.fixture
def spark(tmp_path: Path) -> Iterator[ReparkSession]:
    session = (
        ReparkSession.builder.appName("pytest-row-level")
        .config("datafusion.execution.target_partitions", "8")
        .config("datafusion.optimizer.repartition_file_min_size", "1")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
        .newSession()
    )
    session.conf.set("datafusion.execution.target_partitions", "8")
    session.conf.set("datafusion.optimizer.repartition_file_min_size", "1")
    session.register_memory_catalog("rowlevel", tmp_path)
    session.sql("CREATE NAMESPACE rowlevel.ns")
    session.sql(
        "CREATE TABLE rowlevel.ns.changes USING iceberg AS "
        f"SELECT id, 'new' AS v FROM range({FILES * ROWS + 50}) "
        f"WHERE id % 10 = 3 OR id >= {FILES * ROWS}"
    )
    yield session


def _create(spark: ReparkSession, mode: str, version: int) -> None:
    value = MODES[mode]
    spark.sql(
        f"CREATE TABLE {TABLE} (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ("
        f"'format-version'='{version}', 'write.delete.mode'='{value}', "
        f"'write.update.mode'='{value}', 'write.merge.mode'='{value}')"
    )
    for index in range(FILES):
        spark.sql(
            f"INSERT INTO {TABLE} SELECT /*+ COALESCE(1) */ id, CAST(id AS STRING) "
            f"FROM range({index * ROWS}, {(index + 1) * ROWS})"
        )


def _expected(statement: str) -> list[tuple[int, str]]:
    kind = statement.split("-", maxsplit=1)[0]
    rows = []
    for index in range(FILES * ROWS):
        if index % 10 != 3:
            rows.append((index, str(index)))
        elif kind != "delete":
            rows.append((index, "new"))
    if kind == "merge":
        rows += [(index, "new") for index in range(FILES * ROWS, FILES * ROWS + 50)]
    return rows


def _last_summary(spark: ReparkSession) -> dict[str, Any]:
    query = f"SELECT summary FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
    return dict(spark.sql(query).collect()[0][0])


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("statement", list(STATEMENTS))
@pytest.mark.parametrize("mode", list(MODES))
def test_a_statement_rewrites_each_affected_file_on_its_own(
    spark: ReparkSession, mode: str, statement: str, version: int
) -> None:
    _create(spark, mode, version)
    before = _last_summary(spark)
    assert before["total-data-files"] == str(FILES)
    spark.sql(STATEMENTS[statement]).collect()
    rows = [tuple(row) for row in spark.sql(f"SELECT id, v FROM {TABLE} ORDER BY id").collect()]
    assert rows == _expected(statement)
    summary = _last_summary(spark)
    if mode == "cow":
        assert summary["deleted-data-files"] == str(FILES)
        assert summary["added-data-files"] == str(FILES)
    else:
        assert "deleted-data-files" not in summary
