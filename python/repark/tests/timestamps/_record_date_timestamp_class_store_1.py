from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _date_timestamp_class_store_1_cells import CATALOG, WRITE_ZONE, files_of, read_all, write_all

FIXTURE = Path(__file__).with_name("date_timestamp_class_store_1_spark_oracle.json")


def open_session(engine: str, warehouse: str, iceberg_jar: str | None) -> tuple[Any, Any]:
    if engine == "spark":
        from pyspark.sql import SparkSession, functions

        builder = (
            SparkSession.builder.master("local[1]")
            .appName("date-timestamp-class-store-1")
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
        builder = SparkSession.builder.appName("date-timestamp-class-store-1")
    session = (
        builder.config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.session.timeZone", WRITE_ZONE)
        .getOrCreate()
    )
    return session, functions


def record(
    engine: str, warehouse: str, iceberg_jar: str | None, seed: Path, out: Path, ansi: str | None
) -> None:
    session, functions = open_session(engine, warehouse, iceberg_jar)
    if ansi is not None:
        session.conf.set("spark.sql.ansi.enabled", ansi)
    writes = write_all(session, functions, seed)
    reads = read_all(session)
    session.stop()
    answers = {"writes": writes, "reads": reads, "files": files_of(Path(warehouse))}
    out.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{engine}: {len(writes)} writes, {len(reads)} reads -> {out}")


def read_back(warehouse: str, iceberg_jar: str | None, out: Path) -> None:
    session, _ = open_session("spark", warehouse, iceberg_jar)
    answers = {"spark_reads": read_all(session), "files": files_of(Path(warehouse))}
    session.stop()
    out.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"spark read back {len(answers['spark_reads'])} tables -> {out}")


def oracle(spark_record: Path) -> None:
    answers = json.loads(spark_record.read_text(encoding="utf-8"))
    fixture = {
        "writes": answers["writes"],
        "spark_reads": answers["reads"],
        "spark_files": answers["files"],
    }
    FIXTURE.write_text(json.dumps(fixture, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"oracle {len(fixture['writes'])} writes -> {FIXTURE}")


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("record")
    run.add_argument("--engine", choices=("spark", "repark"), required=True)
    run.add_argument("--seed", type=Path, required=True)
    run.add_argument("--ansi")
    back = commands.add_parser("readback")
    for command in (run, back):
        command.add_argument("--warehouse", required=True)
        command.add_argument("--iceberg-jar")
        command.add_argument("--out", type=Path, required=True)
    keep = commands.add_parser("oracle")
    keep.add_argument("--spark-record", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "record":
        record(args.engine, args.warehouse, args.iceberg_jar, args.seed, args.out, args.ansi)
    elif args.command == "readback":
        read_back(args.warehouse, args.iceberg_jar, args.out)
    else:
        oracle(args.spark_record)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
