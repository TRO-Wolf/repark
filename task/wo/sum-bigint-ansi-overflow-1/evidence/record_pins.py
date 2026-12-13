from __future__ import annotations

import argparse
import ast
import json
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

SHARED = {"MAX", "MIN", "SETS", "DOOR_SETS", "TRANSIENT"}
FUNCTIONS = {"make_views", "door_cells", "extra_cells", "outcome", "answer", "stored", "measure"}


def shared_cells(test_file: Path) -> dict[str, Any]:
    tree = ast.parse(test_file.read_text())
    kept: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in FUNCTIONS:
            kept.append(node)
        elif isinstance(node, ast.AnnAssign | ast.Assign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(target, ast.Name) and target.id in SHARED for target in targets):
                kept.append(node)
    namespace: dict[str, Any] = {"pa": pa, "pq": pq, "re": re, "Any": Any, "Callable": Callable}
    module = ast.Module(body=kept, type_ignores=[])
    exec(compile(module, str(test_file), "exec"), namespace)
    return namespace


def spark_session(root: Path, ansi: str) -> tuple[Any, Any, Any]:
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as spark_functions

    session = (
        SparkSession.builder.master("local[4]")
        .appName("sumbig-pins")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lc.type", "hadoop")
        .config("spark.sql.catalog.lc.warehouse", str(root / "wh"))
        .config("spark.sql.warehouse.dir", str(root / "spark-warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", ansi)
        .getOrCreate()
    )
    return session, spark_functions, Window


def repark_session(root: Path, ansi: str) -> tuple[Any, Any, Any]:
    import repark._native as native
    from repark import ReparkSession
    from repark import functions as repark_functions
    from repark.spark.window import Window

    print("native", native.__file__)
    session = (
        ReparkSession.builder.appName("sumbig-pins")
        .config("spark.sql.catalog.lc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lc.type", "hadoop")
        .config("spark.sql.catalog.lc.warehouse", str(root / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", ansi)
        .getOrCreate()
    )
    return session, repark_functions, Window


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["spark", "repark"], required=True)
    parser.add_argument("--ansi", choices=["true", "false"], required=True)
    parser.add_argument("--test-file", type=Path, required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    cells = shared_cells(args.test_file)
    build = spark_session if args.engine == "spark" else repark_session
    session, functions, window = build(args.root, args.ansi)
    cells["make_views"](session, str(args.root))
    found = cells["measure"](session, functions, window, "lc")
    session.stop()
    args.out.write_text(json.dumps(found, indent=1, sort_keys=True) + "\n")
    print(args.engine, args.ansi, len(found), "cells")


if __name__ == "__main__":
    main()
