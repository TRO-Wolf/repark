from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession

pytestmark = pytest.mark.slow

ORACLE_PATH: Path = Path(__file__).with_name("date_string_parse_1_spark_oracle.json")
_CELLS: dict[str, Any] = json.loads(ORACLE_PATH.read_text(encoding="utf-8"))["cells"]


def _open(cell: dict[str, Any], warehouse: Path) -> ReparkSession:
    session = (
        ReparkSession.builder.appName("date-string-parse-1")
        .config("spark.sql.session.timeZone", cell["zone"])
        .config("spark.sql.ansi.enabled", cell["ansi"])
        .getOrCreate()
    )
    session.register_memory_catalog("sc", str(warehouse))
    return session


def _observe(session: ReparkSession, cell: dict[str, Any]) -> Any:
    sql = cell["sql"]
    if cell["shape"] == "rows":
        return [row[0] for row in session.sql(sql).collect()]
    if cell["shape"] == "schema":
        field = session.sql(sql).schema.fields[0]
        return [field.dataType.simpleString(), field.nullable]
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    session.sql("CREATE TABLE sc.ns.t (id INT, d DATE) USING iceberg")
    session.sql(f"INSERT INTO sc.ns.t {sql}")
    return [row[0] for row in session.sql("SELECT CAST(d AS STRING) FROM sc.ns.t").collect()]


@pytest.mark.parametrize("name", sorted(_CELLS))
def test_a_string_becomes_a_date_as_spark_reads_it(name: str, tmp_path: Path) -> None:
    cell = _CELLS[name]
    session = _open(cell, tmp_path)
    try:
        expected = cell["spark"]
        if isinstance(expected, str):
            with pytest.raises(Exception, match=expected.removeprefix("ERR:")):
                _observe(session, cell)
        else:
            assert _observe(session, cell) == expected
    finally:
        session.stop()
