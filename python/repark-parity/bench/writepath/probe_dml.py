from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import statistics
import tempfile
import time
from pathlib import Path
from typing import Any

LAYOUTS = {
    "cow": ("2", "copy-on-write"),
    "mor": ("2", "merge-on-read"),
    "dv": ("3", "merge-on-read"),
}
STATEMENTS = {
    "create": (
        "CREATE TABLE {t} USING iceberg TBLPROPERTIES ('format-version'='{version}', "
        "'write.merge.mode'='{mode}', 'write.update.mode'='{mode}', "
        "'write.delete.mode'='{mode}') AS SELECT * FROM src"
    ),
    "merge": (
        "MERGE INTO {t} t USING changes s ON t.o_orderkey = s.o_orderkey "
        "WHEN MATCHED THEN UPDATE SET t.o_totalprice = s.o_totalprice "
        "WHEN NOT MATCHED THEN INSERT *"
    ),
    "delete": "DELETE FROM {t} WHERE o_orderkey % 100 = 2",
    "update": "UPDATE {t} SET o_shippriority = 9 WHERE o_orderkey % 100 = 3",
}
CHANGES = """
SELECT o_orderkey, o_custkey, o_orderstatus,
       CAST(o_totalprice + 1 AS DECIMAL(15,2)) AS o_totalprice,
       o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment
FROM src WHERE o_orderkey % 100 = 0
UNION ALL
SELECT o_orderkey + 1000000000 AS o_orderkey, o_custkey, o_orderstatus, o_totalprice,
       o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment
FROM src WHERE o_orderkey % 100 = 1
"""
ANSWER = "SELECT count(*), sum(o_totalprice), sum(o_shippriority), sum(o_orderkey) FROM {t}"
FILES = ("added-data-files", "deleted-data-files", "added-delete-files", "added-files-size")


def pin(cpus: int) -> int:
    """Keep this process, and a JVM it starts, on the first processors that it may use."""
    allowed = sorted(os.sched_getaffinity(0))[:cpus]
    if len(allowed) < cpus:
        raise SystemExit(f"only {len(allowed)} processors are available")
    os.sched_setaffinity(0, set(allowed))
    return len(allowed)


def open_repark(warehouse: Path, allow_debug: bool) -> tuple[Any, bool]:
    """Return a RePark session and whether the module has debug assertions."""
    from repark import ReparkSession, _native

    debug = bool(_native.__debug_assertions__)
    if debug and not allow_debug:
        raise SystemExit("refusing to measure a debug module without --allow-debug")
    builder = (
        ReparkSession.builder.appName("probe-dml")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("repark.sql.allowCreateFormatVersion3", "true")
    )
    return builder.getOrCreate(), debug


def open_spark(warehouse: Path, cpus: int) -> Any:
    """Return a Spark session on the same processors, with the runtime jar from the environment."""
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master(f"local[{cpus}]")
        .config("spark.driver.memory", "16g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


def last_summary(session: Any, table: str) -> dict[str, Any]:
    """Return the operation and the file counts of the newest snapshot."""
    query = f"SELECT operation, summary FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    operation, summary = session.sql(query).collect()[0]
    found = dict(summary)
    return {"operation": operation, **{key: int(found.get(key, 0)) for key in FILES}}


def measure(session: Any, layout: str, table: str) -> dict[str, Any]:
    """Build one table and time each statement on it, in order."""
    version, mode = LAYOUTS[layout]
    row: dict[str, Any] = {}
    for name, text in STATEMENTS.items():
        statement = text.format(t=table, version=version, mode=mode)
        started = time.perf_counter()
        session.sql(statement).collect()
        row[name] = {
            "seconds": time.perf_counter() - started,
            **last_summary(session, table),
        }
    started = time.perf_counter()
    answer = [str(value) for value in session.sql(ANSWER.format(t=table)).collect()[0]]
    row["scan_after"] = {"seconds": time.perf_counter() - started}
    row["answer"] = answer
    return row


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Return the median, minimum and spread of each statement, and the files it wrote."""
    out: dict[str, Any] = {}
    for name in (*STATEMENTS, "scan_after"):
        seconds = [row[name]["seconds"] for row in rows]
        files = {key: rows[-1][name][key] for key in rows[-1][name] if key != "seconds"}
        out[name] = {
            "median_s": round(statistics.median(seconds), 3),
            "min_s": round(min(seconds), 3),
            "spread_s": round(max(seconds) - min(seconds), 3),
            **files,
        }
    return out


def run(args: argparse.Namespace, root: Path, cpus: int) -> dict[str, Any]:
    """Time every repetition on one engine and return the JSON row."""
    debug = None
    if args.engine == "repark":
        session, debug = open_repark(root, args.allow_debug)
    else:
        session = open_spark(root, cpus)
    load = os.getloadavg()[0]
    rows = []
    try:
        session.sql("CREATE NAMESPACE hc.dml").collect()
        session.read.parquet(str(args.source.resolve())).createOrReplaceTempView("src")
        session.sql(CHANGES).createOrReplaceTempView("changes")
        for index in range(args.reps):
            rows.append(measure(session, args.layout, f"hc.dml.t{index}"))
            shutil.rmtree(root / "dml" / f"t{index}")
    finally:
        session.stop()
    answers = {tuple(row["answer"]) for row in rows}
    if len(answers) != 1:
        raise SystemExit(f"the runs disagree: {sorted(answers)}")
    payload = {
        "engine": args.engine,
        "layout": args.layout,
        "cpus": cpus,
        "reps": args.reps,
        "debug_assertions": debug,
        "load1_start": round(load, 2),
        "load1_end": round(os.getloadavg()[0], 2),
        "answer": rows[0]["answer"],
        "cells": summarise(rows),
    }
    if args.engine == "repark":
        payload["max_rss_kb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return payload


def main() -> int:
    """Time row-level writes on one engine and one write layout, and print one JSON row."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("repark", "spark"), required=True)
    parser.add_argument("--layout", choices=tuple(LAYOUTS), required=True)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--cpus", type=int, default=16)
    parser.add_argument("--allow-debug", action="store_true")
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="probe-dml-", dir=args.scratch))
    try:
        payload = run(args, root, pin(args.cpus))
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
