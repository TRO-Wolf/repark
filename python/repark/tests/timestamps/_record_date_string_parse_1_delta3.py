from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

LA = "America/Los_Angeles"
NY = "America/New_York"
SEED = "(1, DATE'2024-01-01'), (2, DATE'2024-06-15')"
STRS = (
    "('2024-06-15T23:00:00-08:00', 'west'), ('2024-06-15T03:04:05+05:30', 'east'), "
    "('2024-06-15 12:34', 'hhmm'), ('2024-06-15', 'plain')"
)
WEST = "(SELECT s FROM sc.ns.strs WHERE k = 'west')"
EAST = "(SELECT s FROM sc.ns.strs WHERE k = 'east')"
HHMM = "(SELECT s FROM sc.ns.strs WHERE k = 'hhmm')"
UNION = "(SELECT d FROM sc.ns.t WHERE id = 1 UNION SELECT s FROM sc.ns.strs WHERE k = 'plain')"
CELLS: dict[str, tuple[str, str, str]] = {
    "d3_in_insert_west": (
        "write",
        "false",
        f"INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t WHERE d IN {WEST}",
    ),
    "d3_in_insert_east": (
        "write",
        "false",
        f"INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t WHERE d IN {EAST}",
    ),
    "d3_not_in_insert_west": (
        "write",
        "false",
        f"INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t WHERE d NOT IN {WEST}",
    ),
    "d3_in_delete_west": ("write", "false", f"DELETE FROM sc.ns.t WHERE d IN {WEST}"),
    "d3_in_merge_delete_west": (
        "write",
        "false",
        f"MERGE INTO sc.ns.t t USING (SELECT id FROM sc.ns.t WHERE d IN {WEST}) src "
        "ON t.id = src.id WHEN MATCHED THEN DELETE",
    ),
    "d3_in_update_west": ("write", "false", f"UPDATE sc.ns.t SET id = id + 100 WHERE d IN {WEST}"),
    "d3_in_read_east": ("rows", "false", f"SELECT id FROM sc.ns.t WHERE d IN {EAST}"),
    "d3_ansi_on_in_insert_west": (
        "write",
        "true",
        f"INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t WHERE d IN {WEST}",
    ),
    "d3_any_insert_hhmm": (
        "write",
        "true",
        f"INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t WHERE d = ANY {HHMM}",
    ),
    "d3_least_insert_hhmm": (
        "write",
        "false",
        "INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t "
        "WHERE least(d, (SELECT max(s) FROM sc.ns.strs WHERE k = 'hhmm')) = d",
    ),
    "d3_ansi_on_union_merge_delete": (
        "write",
        "true",
        f"MERGE INTO sc.ns.t t USING (SELECT id FROM sc.ns.t WHERE d IN {UNION}) src "
        "ON t.id = src.id WHEN MATCHED THEN DELETE",
    ),
}


def _tag(exc: BaseException) -> str:
    found = re.search(r"\[([A-Z][A-Z0-9_.]+)", str(exc))
    return "ERR:" + (found.group(1) if found else type(exc).__name__)


def _strings(rows: list[Any]) -> list[list[str | None]]:
    return [[None if value is None else str(value) for value in row] for row in rows]


def _observe(session: Any, kind: str, sql: str) -> dict[str, Any]:
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    for table in ("t", "e", "strs"):
        session.sql(f"DROP TABLE IF EXISTS sc.ns.{table}")
    session.sql("CREATE TABLE sc.ns.t (id INT, d DATE) USING iceberg")
    session.sql("CREATE TABLE sc.ns.e (id INT, d DATE) USING iceberg")
    session.sql("CREATE TABLE sc.ns.strs (s STRING, k STRING) USING iceberg")
    session.sql(f"INSERT INTO sc.ns.t VALUES {SEED}")
    session.sql(f"INSERT INTO sc.ns.strs VALUES {STRS}")
    try:
        rows = _strings(session.sql(sql).collect())
        answer: dict[str, Any] = {"refused": False, "rows": rows}
    except Exception as exc:
        answer = {"refused": True, "rows": None, "class": _tag(exc)}
    if kind == "write":
        after = session.sql("SELECT id, CAST(d AS STRING) FROM sc.ns.t ORDER BY id").collect()
        answer["rows"] = _strings(after)
    return answer


def _spark_session(warehouse: str, zone: str, ansi: str) -> Any:
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config("spark.sql.catalog.sc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sc.type", "hadoop")
        .config("spark.sql.catalog.sc.warehouse", warehouse)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", zone)
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    return spark


def _repark_session(warehouse: str, zone: str, ansi: str) -> Any:
    from repark import ReparkSession

    session = (
        ReparkSession.builder.appName("date-string-parse-1-delta3")
        .config("spark.sql.session.timeZone", zone)
        .config("spark.sql.ansi.enabled", ansi)
        .getOrCreate()
    )
    session.register_memory_catalog("sc", warehouse)
    return session


def main() -> None:
    engine, label, path = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    oracle = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"cells": {}}
    oracle["oracle"] = (
        "PySpark 4.1.2 + iceberg-spark-runtime-4.1_2.13:1.11.0, local[2]; main 855555b49"
    )
    for name, (kind, ansi, sql) in CELLS.items():
        zone = LA if ansi == "false" else NY
        warehouse = tempfile.mkdtemp()
        if engine == "spark":
            session = _spark_session(warehouse, zone, ansi)
        else:
            session = _repark_session(warehouse, zone, ansi)
        cell = oracle["cells"].setdefault(name, {})
        cell.update({"zone": zone, "ansi": ansi, "kind": kind, "expect": "spark", "sql": sql})
        cell[label] = _observe(session, kind, sql)
        if engine != "spark":
            session.stop()
    if engine == "spark":
        session.stop()
    path.write_text(json.dumps(oracle, indent=1, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
