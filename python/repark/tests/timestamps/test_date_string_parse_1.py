from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession

pytestmark = pytest.mark.slow

ORACLE_PATH: Path = Path(__file__).with_name("date_string_parse_1_spark_oracle.json")
_CELLS: dict[str, Any] = json.loads(ORACLE_PATH.read_text(encoding="utf-8"))["cells"]
DELTA1_PATH: Path = Path(__file__).with_name("date_string_parse_1_delta1_oracle.json")
_DELTA1: dict[str, Any] = json.loads(DELTA1_PATH.read_text(encoding="utf-8"))["cells"]
DELTA3_PATH: Path = Path(__file__).with_name("date_string_parse_1_delta3_oracle.json")
_DELTA3: dict[str, Any] = json.loads(DELTA3_PATH.read_text(encoding="utf-8"))["cells"]
SEED = "(1, DATE'2024-01-01'), (2, DATE'2024-06-15')"
STRS = (
    "('2024-06-15T23:00:00-08:00', 'west'), ('2024-06-15T03:04:05+05:30', 'east'), "
    "('2024-06-15 12:34', 'hhmm'), ('2024-06-15', 'plain')"
)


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


def _strings(rows: list[Any]) -> list[list[str | None]]:
    return [[None if value is None else str(value) for value in row] for row in rows]


def _answer(session: ReparkSession, cell: dict[str, Any]) -> tuple[bool, Any]:
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    session.sql("CREATE TABLE sc.ns.t (id INT, d DATE) USING iceberg")
    session.sql("CREATE TABLE sc.ns.e (id INT, d DATE) USING iceberg")
    session.sql(f"INSERT INTO sc.ns.t VALUES {SEED}")
    try:
        refused, rows = False, _strings(session.sql(cell["sql"]).collect())
    except Exception:
        refused, rows = True, None
    if cell["kind"] == "write":
        after = session.sql("SELECT id, CAST(d AS STRING) FROM sc.ns.t ORDER BY id").collect()
        rows = _strings(after)
    return refused, rows


@pytest.mark.parametrize("name", sorted(_DELTA1))
def test_a_date_constant_refuses_as_main_and_keeps_the_rows_spark_keeps(
    name: str, tmp_path: Path
) -> None:
    cell = _DELTA1[name]
    session = _open(cell, tmp_path)
    try:
        expected = cell[cell["expect"]]
        assert _answer(session, cell) == (expected["refused"], expected["rows"])
    finally:
        session.stop()


@pytest.mark.parametrize("name", sorted(_DELTA3))
def test_an_offset_text_in_a_string_subquery_answers_as_spark(name: str, tmp_path: Path) -> None:
    cell = _DELTA3[name]
    session = _open(cell, tmp_path)
    try:
        session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
        session.sql("CREATE TABLE sc.ns.strs (s STRING, k STRING) USING iceberg")
        session.sql(f"INSERT INTO sc.ns.strs VALUES {STRS}")
        expected = cell[cell["expect"]]
        assert _answer(session, cell) == (expected["refused"], expected["rows"])
    finally:
        session.stop()
