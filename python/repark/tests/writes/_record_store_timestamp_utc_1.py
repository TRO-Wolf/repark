from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _store_timestamp_utc_1_cells import BUILDS, build_cells, cells_of_build, run_cell

FIXTURE = Path(__file__).with_name("store_timestamp_utc_1_spark_oracle.json")


def open_session(engine: str, warehouse: str, iceberg_jar: str | None, build: str) -> Any:
    if engine == "spark":
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.master("local[2]")
            .appName("store-timestamp-utc-1")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.ice.type", "hadoop")
            .config("spark.sql.catalog.ice.warehouse", warehouse)
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
        )
        if iceberg_jar:
            builder = builder.config("spark.jars", iceberg_jar)
        spark = builder.getOrCreate().newSession()
        spark.sparkContext.setLogLevel("OFF")
        spark.conf.set("spark.sql.timestampType", BUILDS[build])
        return spark
    import repark._native
    from repark.spark.session import _reset_active_session_for_tests
    from repark.spark.sql import SparkSession

    print(f"REPARK_NATIVE={repark._native.__file__}", file=sys.stderr)
    _reset_active_session_for_tests()
    return (
        SparkSession.builder.appName("store-timestamp-utc-1")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", warehouse)
        .config("spark.sql.timestampType", BUILDS[build])
        .getOrCreate()
    )


def record(engine: str, warehouse: str, iceberg_jar: str | None, out: Path) -> None:
    results: dict[str, Any] = {}
    for build in BUILDS:
        session = open_session(engine, warehouse, iceberg_jar, build)
        made: set[str] = set()
        for key, cell in cells_of_build(build).items():
            results[key] = run_cell(session, cell, made)
        if engine != "spark":
            session.stop()
    out.write_text(json.dumps(results, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{engine}: {len(results)} cells -> {out}")


def combine(spark_path: Path, main_path: Path, head_path: Path) -> None:
    spark = json.loads(spark_path.read_text(encoding="utf-8"))
    main = json.loads(main_path.read_text(encoding="utf-8"))
    head = json.loads(head_path.read_text(encoding="utf-8"))
    cells: dict[str, Any] = {}
    for key, cell in build_cells().items():
        entry: dict[str, Any] = {"spark": spark[key], "main": main[key]}
        if cell.card_line:
            entry["head"] = head[key]
            entry["expect"] = "head"
        else:
            entry["expect"] = "spark"
        cells[key] = entry
    FIXTURE.write_text(
        json.dumps({"cells": cells}, indent=1, sort_keys=True) + "\n", encoding="utf-8"
    )
    red = sum(1 for entry in cells.values() if entry["main"] != entry[entry["expect"]])
    print(f"{len(cells)} cells, {red} red on main -> {FIXTURE}")


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("record")
    run.add_argument("--engine", choices=("spark", "repark"), required=True)
    run.add_argument("--warehouse", required=True)
    run.add_argument("--iceberg-jar")
    run.add_argument("--out", type=Path, required=True)
    merge = commands.add_parser("combine")
    merge.add_argument("--spark", type=Path, required=True)
    merge.add_argument("--main", type=Path, required=True)
    merge.add_argument("--head", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "record":
        record(args.engine, args.warehouse, args.iceberg_jar, args.out)
    else:
        combine(args.spark, args.main, args.head)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
