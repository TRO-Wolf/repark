from __future__ import annotations

import argparse
import importlib.util
import json
import os
import sys
import types
from pathlib import Path
from typing import Any

TEST = (
    Path(__file__).resolve().parents[5]
    / "python/repark/tests/writes/test_store_string_assign_1_update.py"
)


def stub_imports() -> None:
    if importlib.util.find_spec("pytest") is None:
        stub = types.ModuleType("pytest")
        stub.fixture = lambda function: function
        stub.mark = types.SimpleNamespace(parametrize=lambda *_a, **_k: lambda function: function)
        sys.modules["pytest"] = stub
    if importlib.util.find_spec("repark") is None:
        for name in ("repark", "repark.spark", "repark.spark.session"):
            sys.modules[name] = types.ModuleType(name)
        sys.modules["repark"].ReparkSession = None
        sys.modules["repark.spark.session"]._reset_active_session_for_tests = None


def load_model() -> Any:
    stub_imports()
    spec = importlib.util.spec_from_file_location("store_string_assign_1_update_pins", TEST)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def cell_id(cell: tuple[Any, ...]) -> str:
    group, key, source, combo = cell
    return "/".join((group, key, source, *combo))


def spark_session(warehouse: Path) -> Any:
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.appName("store-string-assign-1-update-pins")
        .master("local[1]")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(warehouse))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    session.sql("CREATE NAMESPACE IF NOT EXISTS ice.ns").collect()
    return session


def repark_session(warehouse: Path) -> Any:
    from repark import ReparkSession

    session = (
        ReparkSession.builder.appName("store-string-assign-1-update-pins")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(warehouse))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    return session


def record(engine: str, out: Path, warehouse: Path, groups: set[str]) -> None:
    model = load_model()
    session = spark_session(warehouse) if engine == "spark" else repark_session(warehouse)
    if engine == "repark":
        import repark

        print("native", repark._native.__file__, flush=True)
    answers = []
    for cell in model.cells():
        group, _, source, _ = cell
        if groups and group not in groups:
            continue
        try:
            got = model.measured(session, cell)
        except Exception as error:
            got = ["setup-failed", str(error).splitlines()[0][:240]]
        answers.append({"id": cell_id(cell), "sql": model.statement(group, source), "answer": got})
    out.write_text(json.dumps(answers, indent=1, default=list) + "\n")
    print("recorded", len(answers), "cells", flush=True)


def answers_of(paths: list[Path]) -> dict[str, Any]:
    return {row["id"]: row["answer"] for path in paths for row in json.loads(path.read_text())}


def check(spark: list[Path], others: list[list[Path]]) -> None:
    model = load_model()
    want = {
        cell_id(cell): json.loads(json.dumps(model.expected(cell), default=list))
        for cell in model.cells()
    }
    measured = answers_of(spark)
    unlike = [key for key, answer in want.items() if measured[key] != answer]
    print(
        "spark", len(measured), "cells; the test's model unlike Spark on", len(unlike), unlike[:5]
    )
    for paths in others:
        answers = answers_of(paths)
        off = sorted(key for key in measured if answers[key] != measured[key])
        print(paths[0].name, "unlike Spark on", len(off), "cells", off[:60])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["spark", "repark", "check"])
    parser.add_argument("paths", nargs="*", type=Path)
    parser.add_argument("--groups", default="")
    parser.add_argument("--spark", nargs="+", type=Path, default=[])
    parser.add_argument("--other", nargs="+", type=Path, action="append", default=[])
    args = parser.parse_args()
    if args.action == "check":
        check(args.spark, args.other)
    else:
        groups = {group for group in args.groups.split(",") if group}
        record(args.action, args.paths[0], args.paths[1], groups)


if __name__ == "__main__":
    main()
