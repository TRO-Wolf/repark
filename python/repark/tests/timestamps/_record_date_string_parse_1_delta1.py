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
VALUES_SOURCE = "VALUES (9, '2024-06-15 12:34') AS v(id, d)"
SUBQUERY_SOURCE = "VALUES (0, '2024-06-15 12:34') AS v(k, x)"
VALUES_SHAPES: dict[str, str] = {
    "star": "INSERT INTO sc.ns.t SELECT * FROM {v}",
    "cols": "INSERT INTO sc.ns.t SELECT id, d FROM {v}",
    "paren": "INSERT INTO sc.ns.t SELECT * FROM (VALUES (9, '2024-06-15 12:34')) AS v(id, d)",
    "where": "INSERT INTO sc.ns.t SELECT * FROM {v} WHERE id > 0",
    "order": "INSERT INTO sc.ns.t SELECT * FROM {v} ORDER BY id",
    "limit": "INSERT INTO sc.ns.t SELECT * FROM {v} LIMIT 1",
    "distinct": "INSERT INTO sc.ns.t SELECT DISTINCT * FROM {v}",
    "nested": "INSERT INTO sc.ns.t SELECT * FROM (SELECT * FROM {v}) q",
    "nested_cols": "INSERT INTO sc.ns.t SELECT id, d FROM (SELECT id, d FROM {v} WHERE id > 0) q",
    "union_vals": "INSERT INTO sc.ns.t SELECT * FROM {v} "
    "UNION ALL SELECT * FROM VALUES (10, '2024-06-15 12:34') AS w(id, d)",
    "cte_post": "INSERT INTO sc.ns.t WITH q AS (SELECT * FROM {v}) SELECT * FROM q",
    "join": "INSERT INTO sc.ns.t SELECT v.id, v.d FROM {v} JOIN sc.ns.t o ON o.id = 1",
    "expr": "INSERT INTO sc.ns.t SELECT id + 0, d FROM {v}",
    "agg": "INSERT INTO sc.ns.t SELECT max(id), max(d) FROM {v}",
    "collist": "INSERT INTO sc.ns.t (id, d) SELECT * FROM {v}",
    "collist_rev": "INSERT INTO sc.ns.t (d, id) SELECT * "
    "FROM VALUES ('2024-06-15 12:34', 9) AS v(d, id)",
    "scalar_subquery": "INSERT INTO sc.ns.t SELECT 9, (SELECT max(x) FROM {s})",
}
CELLS.update(
    {
        f"d2_values_{name}": ("write", "spark", sql.format(v=VALUES_SOURCE, s=SUBQUERY_SOURCE))
        for name, sql in VALUES_SHAPES.items()
    }
)
CELLS.update(
    {
        "d2_values_in_subquery": (
            "write",
            "spark",
            "INSERT INTO sc.ns.t SELECT id + 10, d FROM sc.ns.t "
            f"WHERE d IN (SELECT x FROM {SUBQUERY_SOURCE})",
        ),
        "d2_to_date_far_year_type": ("rows", "spark", "SELECT typeof(to_date('+1000000-01-01'))"),
        "d2_to_date_chrono_edge_type": ("rows", "spark", "SELECT typeof(to_date('262143-12-31'))"),
        "d2_to_date_far_year_filter": (
            "rows",
            "spark",
            "SELECT id FROM sc.ns.t WHERE to_date('+1000000-01-01') = d",
        ),
        "d2_to_date_far_year_column": (
            "rows",
            "spark",
            "SELECT count(*) FROM sc.ns.t "
            "WHERE to_date(concat('+100000', CAST(id AS STRING), '-01-01')) = DATE'2024-06-15'",
        ),
    }
)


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
        "PySpark 4.1.2 + iceberg-spark-runtime-4.1_2.13:1.11.0, local[2]; main 1cd3bbb4c"
    )
    for name, (kind, expect, sql) in CELLS.items():
        cell = oracle["cells"].setdefault(name, {})
        cell.update({"zone": NY, "ansi": "true", "kind": kind, "expect": expect, "sql": sql})
        cell[engine if engine == "spark" else "main"] = _observe(session, kind, sql)
    session.stop()
    path.write_text(json.dumps(oracle, indent=1, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
