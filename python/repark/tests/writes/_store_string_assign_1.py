from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

ORACLE_PATH = Path(__file__).with_name("store_string_assign_1_spark_oracle.json")
SOURCE = "ice.g.src"


def load_cells() -> dict[str, dict[str, Any]]:
    return json.loads(ORACLE_PATH.read_text(encoding="utf-8"))["cells"]


def condition(error: BaseException) -> str:
    found = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(error))
    return found.group(1) if found else type(error).__name__


def prepare(session: Any, cell: dict[str, Any]) -> None:
    session.conf.set("spark.sql.session.timeZone", cell["zone"])
    session.conf.set("spark.sql.ansi.enabled", cell["ansi"])
    session.sql("CREATE NAMESPACE IF NOT EXISTS ice.g")
    session.sql(f"CREATE TABLE IF NOT EXISTS {SOURCE} (id INT, n INT) USING iceberg")
    if session.sql(f"SELECT count(*) FROM {SOURCE}").collect()[0][0] == 0:
        session.sql(f"INSERT INTO {SOURCE} SELECT 1, 1 UNION ALL SELECT 2, 2 UNION ALL SELECT 3, 3")


def pick(field: Any) -> str:
    if field.dataType.typeName() == "timestamp":
        return f"unix_micros({field.name})"
    return f"CAST({field.name} AS STRING)"


def readback(session: Any, table: str) -> list[list[str | None]]:
    picks = [pick(field) for field in session.table(table).schema.fields]
    try:
        rows = session.sql(f"SELECT {', '.join(picks)} FROM {table}").collect()
    except Exception as error:
        return [["unreadable", condition(error)]]
    return sorted(([None if v is None else str(v) for v in row] for row in rows), key=repr)


def replay(session: Any, cell: dict[str, Any], table: str) -> dict[str, Any]:
    prepare(session, cell)
    session.sql(f"CREATE TABLE {table} (id INT, c {cell['type']}) USING iceberg")
    session.sql(f"INSERT INTO {table} SELECT 1, {cell['seed']}")
    answer: dict[str, Any] = {"stored": True}
    try:
        for statement in cell["statements"]:
            sql = statement.format(t=table, src=SOURCE)
            if sql.startswith("DF:"):
                _, mode, body = sql.split(":", 2)
                frame = session.sql(body)
                if mode == "insertInto":
                    frame.write.insertInto(table)
                else:
                    frame.writeTo(table).append()
            else:
                session.sql(sql).collect()
    except Exception as error:
        answer = {"stored": False, "condition": condition(error)}
    answer["rows"] = readback(session, table)
    return answer
