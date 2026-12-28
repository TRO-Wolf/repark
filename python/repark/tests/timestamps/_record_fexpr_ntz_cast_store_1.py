from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _fexpr_ntz_cast_store_1_cells import CATALOG, WRITE_ZONE, read_all, write_all

FIXTURE = Path(__file__).with_name("fexpr_ntz_cast_store_1_spark_oracle.json")


def open_session(engine: str, warehouse: str, iceberg_jar: str | None) -> tuple[Any, Any]:
    if engine == "spark":
        from pyspark.sql import SparkSession, functions

        builder = (
            SparkSession.builder.master("local[1]")
            .appName("fexpr-ntz-cast-store-1")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.ui.enabled", "false")
        )
        if iceberg_jar:
            builder = builder.config("spark.jars", iceberg_jar)
    else:
        from repark.spark import functions
        from repark.spark.session import _reset_active_session_for_tests
        from repark.spark.sql import SparkSession

        _reset_active_session_for_tests()
        builder = SparkSession.builder.appName("fexpr-ntz-cast-store-1")
    session = (
        builder.config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.session.timeZone", WRITE_ZONE)
        .getOrCreate()
    )
    return session, functions


def record(engine: str, warehouse: str, iceberg_jar: str | None, seed: Path, out: Path) -> None:
    session, functions = open_session(engine, warehouse, iceberg_jar)
    answers = {"writes": write_all(session, functions, seed), "reads": read_all(session)}
    session.stop()
    out.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{engine}: {len(answers['writes'])} writes, {len(answers['reads'])} reads -> {out}")


def read_back(warehouse: str, iceberg_jar: str | None, out: Path) -> None:
    session, _ = open_session("spark", warehouse, iceberg_jar)
    answers = {"reads": read_all(session)}
    session.stop()
    out.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"spark read back {len(answers['reads'])} tables -> {out}")


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("record")
    run.add_argument("--engine", choices=("spark", "repark"), required=True)
    run.add_argument("--seed", type=Path, required=True)
    back = commands.add_parser("readback")
    for command in (run, back):
        command.add_argument("--warehouse", required=True)
        command.add_argument("--iceberg-jar")
        command.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "record":
        record(args.engine, args.warehouse, args.iceberg_jar, args.seed, args.out)
    else:
        read_back(args.warehouse, args.iceberg_jar, args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
