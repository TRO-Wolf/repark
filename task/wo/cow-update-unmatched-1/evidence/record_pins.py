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
    Path(__file__).resolve().parents[4]
    / "python/repark/tests/writes/test_cow_update_unmatched_1.py"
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
    spec = importlib.util.spec_from_file_location("cow_update_unmatched_1_pins", TEST)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def cells(model: Any) -> list[tuple[str, str, str, tuple[Any, ...], tuple[str, ...]]]:
    groups = (
        ("update", "copy-on-write", model.FAMILIES, model.TARGETS),
        ("update", "copy-on-write", model.REFUSED_ON_MAIN, model.SHORT),
        ("update", "merge-on-read", model.FAMILIES, model.SHORT),
        ("merge", "copy-on-write", model.FAMILIES, model.SHORT),
    )
    out = []
    for verb, mode, families, grid in groups:
        for name in sorted(families):
            for cell in grid:
                out.append(
                    (f"{verb}/{mode}/{name}/v{'/'.join(cell)}", verb, mode, families[name], cell)
                )
    return out


def spark_session(warehouse: Path) -> Any:
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.appName("cow-update-unmatched-1-pins")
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
        ReparkSession.builder.appName("cow-update-unmatched-1-pins")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(warehouse))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    return session


def run_cell(session: Any, model: Any, verb: str, mode: str, family: Any, cell: Any) -> Any:
    fmt, layout, ansi = cell
    session.conf.set("spark.sql.ansi.enabled", ansi)
    name = model.seeded(session, family, fmt, layout, mode)
    try:
        session.sql(model.STATEMENTS[verb].format(t=name, e=family[4])).collect()
    except Exception as error:
        return {"error": str(error).splitlines()[0][:240]}
    rows = session.sql(f"SELECT id, c FROM {name} ORDER BY id").collect()
    return {"rows": [[int(row[0]), str(row[1])] for row in rows]}


def record(engine: str, out: Path, warehouse: Path) -> None:
    model = load_model()
    session = spark_session(warehouse) if engine == "spark" else repark_session(warehouse)
    if engine == "repark":
        import repark

        print("native", repark._native.__file__, flush=True)
    answers = [
        {"id": cell_id, "sql": model.STATEMENTS[verb].format(t="{t}", e=family[4]), **answer}
        for cell_id, verb, mode, family, cell in cells(model)
        for answer in [run_cell(session, model, verb, mode, family, cell)]
    ]
    out.write_text(json.dumps(answers, indent=1) + "\n")
    print("recorded", len(answers), "cells", flush=True)


def check(spark: Path, others: list[Path]) -> None:
    model = load_model()
    want = {
        cell_id: [list(row) for row in model.spark_rows(family)]
        for cell_id, _, _, family, _ in cells(model)
    }
    measured = {row["id"]: row for row in json.loads(spark.read_text())}
    unlike = [key for key, rows in want.items() if measured[key].get("rows") != rows]
    print(
        "spark", len(measured), "cells; the test's model unlike Spark on", len(unlike), unlike[:5]
    )
    for path in others:
        answers = {row["id"]: row for row in json.loads(path.read_text())}
        off = sorted(
            key for key in measured if answers[key].get("rows") != measured[key].get("rows")
        )
        print(path.name, "unlike Spark on", len(off), "cells", off[:40])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["spark", "repark", "check"])
    parser.add_argument("paths", nargs="+", type=Path)
    args = parser.parse_args()
    if args.action == "check":
        check(args.paths[0], args.paths[1:])
    else:
        record(args.action, args.paths[0], args.paths[1])


if __name__ == "__main__":
    main()
