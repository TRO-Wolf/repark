from __future__ import annotations

import json
import os
import re
import shutil
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

SOURCE = "ice.ns.src"
SOURCES = {"column": "s", "expression": "concat(s, '')"}
TYPES = ["FLOAT", "DOUBLE"]
DOORS = ["insert_select", "insert_into", "write_to_append", "save_as_table_append"]
ICEBERG = "org.apache.iceberg.spark"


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


class Cells:
    def __init__(self, spark: Any) -> None:
        self.spark = spark
        self.count = 0

    def target(self, dtype: str) -> str:
        self.count += 1
        name = f"ice.ns.t{self.count}"
        self.spark.sql(f"CREATE TABLE {name} (id INT, d {dtype}) USING iceberg").collect()
        self.spark.sql(f"INSERT INTO {name} VALUES (0, CAST(0 AS {dtype}))").collect()
        return name

    def rows(self, name: str) -> list[list[Any]]:
        found = self.spark.sql(f"SELECT id, CAST(d AS STRING) FROM {name} ORDER BY id").collect()
        return [[row[0], row[1]] for row in found]

    def door(self, kind: str, name: str, source: str) -> None:
        if kind == "insert_select":
            self.spark.sql(f"INSERT INTO {name} SELECT id, {source} FROM {SOURCE}").collect()
            return
        frame = self.spark.sql(f"SELECT id, {source} AS d FROM {SOURCE}")
        if kind == "insert_into":
            frame.write.insertInto(name)
        elif kind == "write_to_append":
            frame.writeTo(name).append()
        else:
            frame.write.mode("append").saveAsTable(name)

    def cell(self, run: Callable[[str], None], dtype: str) -> dict[str, Any]:
        name = self.target(dtype)
        status, exc = "ok", None
        try:
            run(name)
        except Exception as error:
            status, exc = "ERR:" + error_class(error), type(error).__name__
        return {"status": status, "exc": exc, "rows": self.rows(name)}


def error_class(error: Exception) -> str:
    text = str(error)
    found = re.search(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]", text)
    if found:
        return found.group(1)
    if "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST" in text:
        return "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"
    return type(error).__name__ + ":" + text.splitlines()[0][:120]


def record(cells: Cells, ansi: str, dtype: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for src in sorted(SOURCES):
        for kind in DOORS:
            out[f"ansi_{ansi}|refuse|{kind}|{src}|{dtype}"] = cells.cell(
                lambda name, kind=kind, src=src: cells.door(kind, name, SOURCES[src]), dtype
            )
    out[f"ansi_{ansi}|literal|insert_select|lit|{dtype}"] = cells.cell(
        lambda name: cells.spark.sql(f"INSERT INTO {name} SELECT 2 AS id, '2.5' AS d").collect(),
        dtype,
    )
    for kind in DOORS:
        for cast in TYPES:
            out[f"ansi_{ansi}|ecast|{kind}|cast_{cast.lower()}|{dtype}"] = cells.cell(
                lambda name, kind=kind, cast=cast: cells.door(kind, name, f"CAST(s AS {cast})"),
                dtype,
            )
    out[f"ansi_{ansi}|overwrite|insert_overwrite|column|{dtype}"] = cells.cell(
        lambda name: cells.spark.sql(
            f"INSERT OVERWRITE {name} SELECT id, s FROM {SOURCE}"
        ).collect(),
        dtype,
    )
    return out


def main() -> None:
    engine, out_path, warehouse = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
    shutil.rmtree(warehouse, ignore_errors=True)
    Path(warehouse).mkdir(parents=True)
    spark = session(engine, warehouse)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS ice.ns").collect()
    spark.sql(f"CREATE TABLE {SOURCE} (id INT, s STRING) USING iceberg").collect()
    spark.sql(f"INSERT INTO {SOURCE} VALUES (2, '2.5')").collect()
    cells = Cells(spark)
    out: dict[str, dict[str, Any]] = {}
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        for dtype in TYPES:
            out.update(record(cells, ansi, dtype))
    with out_path.open("w") as handle:
        json.dump(out, handle, indent=1, sort_keys=True)
    print("cells", len(out))


main()
