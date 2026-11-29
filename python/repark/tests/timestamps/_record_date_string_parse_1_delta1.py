from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

NY = "America/New_York"
SEED = "(1, DATE'2024-01-01'), (2, DATE'2024-06-15')"
CELLS: dict[str, tuple[str, str, str]] = {
    "f1_values_hhmm": ("write", "spark", "INSERT INTO sc.ns.t VALUES (9, '2024-06-15 12:34')"),
    "f2_overwrite_twice": (
        "write",
        "spark",
        "INSERT OVERWRITE sc.ns.t SELECT id, CAST('x' AS DATE) FROM sc.ns.e "
        "WHERE CASE WHEN id > 5 THEN CAST('x' AS DATE) END IS NULL",
    ),
    "f3_overwrite_coalesce": (
        "write",
        "spark",
        "INSERT OVERWRITE sc.ns.t SELECT id, coalesce(CAST('x' AS DATE), DATE'2024-01-01') "
        "FROM sc.ns.e",
    ),
    "ow_column_cast_divide": (
        "write",
        "spark",
        "INSERT OVERWRITE sc.ns.t SELECT CAST(1 / 0 AS INT), CAST(CAST(id AS STRING) AS DATE) "
        "FROM sc.ns.e",
    ),
    "ow_typed_literal_divide": (
        "write",
        "spark",
        "INSERT OVERWRITE sc.ns.t SELECT CAST(1 / 0 AS INT), DATE'2024-01-01' FROM sc.ns.e",
    ),
    "back_ow_column_cast_empty": (
        "write",
        "main",
        "INSERT OVERWRITE sc.ns.t SELECT id, CAST(CAST(id AS STRING) AS DATE) FROM sc.ns.e",
    ),
    "back_shielded_constant": (
        "rows",
        "main",
        "SELECT coalesce(CAST('x' AS DATE), d) FROM sc.ns.e",
    ),
    "back_arrow_parsed_constant": ("rows", "main", "SELECT CAST('20240615' AS DATE)"),
    "back_to_date_invalid_literal": ("rows", "main", "SELECT to_date('x')"),
}


def _tag(exc: BaseException) -> str:
    found = re.search(r"\[([A-Z][A-Z0-9_.]+)", str(exc))
    return "ERR:" + (found.group(1) if found else type(exc).__name__)


def _strings(rows: list[Any]) -> list[list[str | None]]:
    return [[None if value is None else str(value) for value in row] for row in rows]


def _observe(session: Any, kind: str, sql: str) -> dict[str, Any]:
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    session.sql("DROP TABLE IF EXISTS sc.ns.t")
    session.sql("DROP TABLE IF EXISTS sc.ns.e")
    session.sql("CREATE TABLE sc.ns.t (id INT, d DATE) USING iceberg")
    session.sql("CREATE TABLE sc.ns.e (id INT, d DATE) USING iceberg")
    session.sql(f"INSERT INTO sc.ns.t VALUES {SEED}")
    try:
        rows = _strings(session.sql(sql).collect())
        answer: dict[str, Any] = {"refused": False, "rows": rows}
    except Exception as exc:
        answer = {"refused": True, "rows": None, "class": _tag(exc)}
    if kind == "write":
        after = session.sql("SELECT id, CAST(d AS STRING) FROM sc.ns.t ORDER BY id").collect()
        answer["rows"] = _strings(after)
    return answer


def _spark_session(warehouse: str) -> Any:
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config("spark.sql.catalog.sc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sc.type", "hadoop")
        .config("spark.sql.catalog.sc.warehouse", warehouse)
        .config("spark.sql.session.timeZone", NY)
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _repark_session(warehouse: str) -> Any:
    from repark import ReparkSession

    session = (
        ReparkSession.builder.appName("date-string-parse-1-delta1")
        .config("spark.sql.session.timeZone", NY)
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    session.register_memory_catalog("sc", warehouse)
    return session


def main() -> None:
    engine, path = sys.argv[1], Path(sys.argv[2])
    warehouse = tempfile.mkdtemp()
    session = _spark_session(warehouse) if engine == "spark" else _repark_session(warehouse)
    oracle = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"cells": {}}
    oracle["oracle"] = (
        "PySpark 4.1.2 + iceberg-spark-runtime-4.1_2.13:1.11.0, local[2]; main 862d7155a"
    )
    for name, (kind, expect, sql) in CELLS.items():
        cell = oracle["cells"].setdefault(name, {})
        cell.update({"zone": NY, "ansi": "true", "kind": kind, "expect": expect, "sql": sql})
        cell[engine if engine == "spark" else "main"] = _observe(session, kind, sql)
    session.stop()
    path.write_text(json.dumps(oracle, indent=1, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
