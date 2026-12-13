from __future__ import annotations

import json
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Any

SOURCE = "ice.ns.src"
VIEW = "v_case"
ICEBERG = "org.apache.iceberg.spark"
ROW_SOURCES = {
    "case": "CASE WHEN id > 2 THEN s ELSE '1.5' END",
    "case_no_else": "CASE id WHEN 2 THEN s END",
    "coalesce": "coalesce(s, '0')",
    "nvl": "nvl(s, s2)",
    "ifnull": "ifnull(s, '')",
    "nvl2": "nvl2(s2, s, '0')",
    "if": "IF(id > 2, s, '')",
    "first_value": "first_value(s) OVER (PARTITION BY id ORDER BY id)",
    "lag": "lag(s) OVER (ORDER BY id)",
    "max_over": "max(s) OVER (PARTITION BY id)",
    "scalar_subquery": f"(SELECT max(s) FROM {SOURCE})",
}
BODY_SOURCES = {
    "max_grouped": f"SELECT id, max(s) AS d FROM {SOURCE} GROUP BY id",
    "min_global": f"SELECT 2 AS id, min(s) AS d FROM {SOURCE}",
}
NESTED = {
    "coalesce_case": f"SELECT id, coalesce(CASE WHEN id > 2 THEN s END, s2) AS d FROM {SOURCE}",
    "nvl_if": f"SELECT id, nvl(IF(id > 2, s, NULL), '') AS d FROM {SOURCE}",
    "max_nvl": f"SELECT id, max(nvl(s, '0')) AS d FROM {SOURCE} GROUP BY id",
    "coalesce_max": f"SELECT id, coalesce(max(s), '0') AS d FROM {SOURCE} GROUP BY id",
    "cte": f"WITH q AS (SELECT id, coalesce(s, '0') AS c FROM {SOURCE}) SELECT id, c AS d FROM q",
    "view": f"SELECT id, c AS d FROM {VIEW}",
    "subquery": (
        f"SELECT id, c AS d FROM "
        f"(SELECT id, CASE WHEN id > 2 THEN s ELSE '0' END AS c FROM {SOURCE}) q"
    ),
    "join": f"SELECT a.id, coalesce(a.s, b.s2) AS d FROM {SOURCE} a JOIN {SOURCE} b ON a.id = b.id",
    "distinct": f"SELECT DISTINCT id, coalesce(s, '0') AS d FROM {SOURCE}",
    "window_case": (
        f"SELECT id, max(CASE WHEN id > 2 THEN s END) OVER (PARTITION BY id) AS d FROM {SOURCE}"
    ),
    "subquery_nvl": f"SELECT id, (SELECT max(nvl(s, '0')) FROM {SOURCE}) AS d FROM {SOURCE}",
    "union_arm": (
        f"SELECT id, coalesce(s, '0') AS d FROM {SOURCE} UNION ALL SELECT id + 10, s2 FROM {SOURCE}"
    ),
}
MIXED = {
    "case_double": "CASE WHEN id > 2 THEN 1.5D ELSE s END",
    "coalesce_double": "coalesce(s, 1.5D)",
    "if_double": "IF(id > 2, 1.5D, s)",
    "nvl2_double": "nvl2(s2, s, 1.5D)",
}
VOID = "CASE WHEN id > 2 THEN NULL END"
STRING_TARGET = ["case", "coalesce", "if", "first_value", "scalar_subquery", "max_grouped"]
DOORS = ["insert_select", "insert_into", "write_to_append", "save_as_table_append"]
SEEDS = {"DOUBLE": "CAST(0 AS DOUBLE)", "FLOAT": "CAST(0 AS FLOAT)", "STRING": "'0'"}


def body_of(name: str) -> str:
    if name in BODY_SOURCES:
        return BODY_SOURCES[name]
    if name in NESTED:
        return NESTED[name]
    expr = ROW_SOURCES.get(name) or MIXED.get(name) or VOID
    return f"SELECT id, {expr} AS d FROM {SOURCE}"


def session(engine: str, warehouse: str) -> Any:
    if engine == "spark":
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
            .config("spark.sql.extensions", f"{ICEBERG}.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.ice", f"{ICEBERG}.SparkCatalog")
            .config("spark.sql.catalog.ice.type", "hadoop")
            .config("spark.sql.catalog.ice.warehouse", warehouse)
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        return spark
    from repark import ReparkSession

    spark = ReparkSession.builder.getOrCreate()
    spark.register_memory_catalog("ice", warehouse)
    return spark


def error_class(error: Exception) -> str:
    text = str(error)
    if "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST" in text:
        return "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"
    found = re.search(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]", text)
    if found:
        return found.group(1)
    return type(error).__name__ + ":" + text.splitlines()[0][:120]


class Cells:
    def __init__(self, spark: Any) -> None:
        self.spark = spark
        self.count = 0

    def target(self, dtype: str) -> str:
        self.count += 1
        name = f"ice.ns.t{self.count}"
        self.spark.sql(f"CREATE TABLE {name} (id INT, d {dtype}) USING iceberg").collect()
        self.spark.sql(f"INSERT INTO {name} VALUES (0, {SEEDS[dtype]})").collect()
        return name

    def rows(self, name: str) -> list[list[Any]]:
        found = self.spark.sql(f"SELECT id, CAST(d AS STRING) FROM {name} ORDER BY id").collect()
        return [[row[0], row[1]] for row in found]

    def door(self, kind: str, name: str, body: str) -> None:
        if kind == "insert_select":
            self.spark.sql(f"INSERT INTO {name} {body}").collect()
            return
        frame = self.spark.sql(body)
        if kind == "insert_into":
            frame.write.insertInto(name)
        elif kind == "write_to_append":
            frame.writeTo(name).append()
        else:
            frame.write.mode("append").saveAsTable(name)

    def cell(self, kind: str, source: str, dtype: str) -> dict[str, Any]:
        name = self.target(dtype)
        status = "ok"
        try:
            self.door(kind, name, body_of(source))
        except Exception as error:
            status = "ERR:" + error_class(error)
        return {"status": status, "rows": self.rows(name)}


def record(cells: Cells, ansi: str) -> dict[str, dict[str, Any]]:
    plan: list[tuple[str, str, str, str]] = []
    for source in [*ROW_SOURCES, *BODY_SOURCES]:
        plan += [("slice", kind, source, "DOUBLE") for kind in DOORS]
        plan.append(("slice", "insert_select", source, "FLOAT"))
    plan += [("nested", "insert_select", source, "DOUBLE") for source in NESTED]
    plan += [("mixed", kind, source, "DOUBLE") for source in MIXED for kind in DOORS]
    plan += [("void", kind, "void", "DOUBLE") for kind in DOORS]
    plan += [("string", "insert_select", source, "STRING") for source in STRING_TARGET]
    out: dict[str, dict[str, Any]] = {}
    for family, kind, source, dtype in plan:
        label = "case_null" if source == "void" else source
        out[f"ansi_{ansi}|{family}|{kind}|{label}|{dtype}"] = cells.cell(kind, source, dtype)
    return out


def main() -> None:
    engine, out_path, warehouse = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
    shutil.rmtree(warehouse, ignore_errors=True)
    Path(warehouse).mkdir(parents=True)
    spark = session(engine, warehouse)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS ice.ns").collect()
    spark.sql(f"CREATE TABLE {SOURCE} (id INT, s STRING, s2 STRING) USING iceberg").collect()
    spark.sql(f"INSERT INTO {SOURCE} VALUES (2, '2.5', 'x')").collect()
    cells = Cells(spark)
    out: dict[str, dict[str, Any]] = {}
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        spark.sql(
            f"CREATE OR REPLACE TEMPORARY VIEW {VIEW} AS "
            f"SELECT id, CASE WHEN id > 2 THEN s ELSE '0' END AS c FROM {SOURCE}"
        ).collect()
        out.update(record(cells, ansi))
    with out_path.open("w") as handle:
        json.dump(out, handle, indent=1, sort_keys=True)
    print("cells", len(out))


main()
