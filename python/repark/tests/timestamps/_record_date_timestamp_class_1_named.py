from __future__ import annotations

import argparse
import gzip
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _date_timestamp_class_1_cells import NTZ_TYPE
from _date_timestamp_class_1_named_cells import (
    APPEND_KINDS,
    CATALOG,
    NAMED_FILE,
    ORACLE_FILE,
    answers_of,
    append_all,
    causes_of,
    compared_parts,
    named_cells,
    read_appends,
)

from repark_parity.scoreboard.encoding import read_records
from repark_parity.scoreboard.grid import write_cells


def open_session(engine: str, warehouse: str, built: dict | None) -> tuple[Any, Any]:
    if engine == "spark":
        from pyspark.sql import SparkSession, functions

        builder = (
            SparkSession.builder.master("local[1]")
            .appName("date-timestamp-class-1-named")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.ui.enabled", "false")
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        )
    else:
        from repark.spark import functions
        from repark.spark.session import _reset_active_session_for_tests
        from repark.spark.sql import SparkSession

        _reset_active_session_for_tests()
        builder = SparkSession.builder.appName("date-timestamp-class-1-named")
    builder = (
        builder.config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
    )
    for key, value in (built or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate(), functions


def dumps(value: Any, depth: int) -> str:
    inline = json.dumps(value, sort_keys=True)
    if not isinstance(value, dict) or not value or (depth > 1 and len(inline) <= 96):
        return inline
    pad = " " * (depth + 1)
    items = [f"{pad}{json.dumps(key)}: {dumps(value[key], depth + 1)}" for key in sorted(value)]
    return "{\n" + ",\n".join(items) + "\n" + " " * depth + "}"


def record_cells() -> None:
    chosen = named_cells()
    with tempfile.TemporaryDirectory(dir=os.environ["SCOREBOARD_OUTPUT_ROOT"]) as scratch:
        cases = Path(scratch) / "cases.jsonl"
        write_cells(cases, chosen)
        destination = Path(scratch) / "run"
        command = [sys.executable, "-m", "repark_parity.scoreboard", "record"]
        subprocess.run([*command, str(cases), str(destination)], check=True)
        answers = read_records(destination / "spark.jsonl")
    with gzip.open(ORACLE_FILE, "wt", encoding="utf-8") as handle:
        for cell in chosen:
            row = {"cell": cell, "spark": answers[cell["id"]]}
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def record_appends(engine: str, kinds: tuple, warehouse: str, seed: Path, out: Path) -> None:
    assert len({json.dumps(APPEND_KINDS[kind]) for kind in kinds}) == 1
    session, functions = open_session(engine, warehouse, APPEND_KINDS[kinds[0]])
    writes = append_all(session, functions, kinds, seed)
    stored = sorted(name for name, outcome in writes.items() if outcome == "stored")
    reads = read_appends(session, stored)
    session.stop()
    answers = {"writes": writes, "reads": reads}
    out.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def record_today(spark_appends: list[Path], work: Path) -> None:
    with gzip.open(ORACLE_FILE, "rt", encoding="utf-8") as handle:
        rows = [json.loads(line) for line in handle]
    found = answers_of(rows, None, work / "default")
    found.update(answers_of(rows, NTZ_TYPE, work / "built"))
    named = json.loads(NAMED_FILE.read_text(encoding="utf-8"))
    named["cells"] = {}
    for row in rows:
        cell_id = row["cell"]["id"]
        spark, head = compared_parts(row["spark"], found[cell_id])
        keys = sorted(key for key in set(spark) | set(head) if spark.get(key) != head.get(key))
        if keys:
            named["cells"][cell_id] = {
                "causes": causes_of(cell_id, keys),
                "spark": {key: spark.get(key) for key in keys},
                "today": {key: head.get(key) for key in keys},
            }
    spark_writes: dict[str, str] = {}
    spark_reads: dict[str, dict] = {}
    for path in spark_appends:
        answers = json.loads(path.read_text(encoding="utf-8"))
        spark_writes.update(answers["writes"])
        spark_reads.update(answers["reads"])
    head_writes = {}
    for kinds in (("def", "rt"), ("blt",)):
        session, functions = open_session(
            "repark", str(work / "ice" / kinds[0]), APPEND_KINDS[kinds[0]]
        )
        head_writes.update(append_all(session, functions, kinds, work / "seed" / kinds[0]))
        session.stop()
    named["appends"] = {
        name: {
            "causes": ["R-011"] if name.startswith("a_def_") else ["O2", "R-011"],
            "spark": {"outcome": outcome, "reads": spark_reads.get(name)},
            "today": {"outcome": head_writes[name]},
        }
        for name, outcome in sorted(spark_writes.items())
        if head_writes[name] != outcome
    }
    NAMED_FILE.write_text(dumps(named, 0) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("cells")
    appends = commands.add_parser("appends")
    appends.add_argument("--engine", choices=("spark", "repark"), required=True)
    appends.add_argument("--kinds", required=True)
    appends.add_argument("--warehouse", required=True)
    appends.add_argument("--seed", type=Path, required=True)
    appends.add_argument("--out", type=Path, required=True)
    today = commands.add_parser("today")
    today.add_argument("--spark-appends", type=Path, nargs="+", required=True)
    today.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "cells":
        record_cells()
    elif args.command == "appends":
        kinds = tuple(args.kinds.split(","))
        record_appends(args.engine, kinds, args.warehouse, args.seed, args.out)
    else:
        record_today(args.spark_appends, args.work)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
