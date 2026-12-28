from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

from _merge_source_pinned_cases import (
    FORMS,
    LISTED,
    MODES,
    ROWS,
    SPARK_VIEW,
    create_target,
    first_line,
    judge,
    merge,
    seed,
    source_of,
    start_thread,
    start_writer,
    stop_thread,
    stop_writer,
)

RUNS = int(os.environ.get("MERGE_SOURCE_PINNED_RUNS", "20"))


def session(warehouse: Path) -> Any:
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )


def record_row(spark: Any, warehouse: Path, name: str, mode: str) -> dict[str, Any]:
    from pyspark.sql import functions

    row = ROWS[name]
    source = source_of(spark, row["source"], SPARK_VIEW)
    stop = warehouse.parent / f"stop-{name}-{mode}"
    writer = None
    if row["thread"] == "load":
        writer = start_writer(os.environ["REPARK_PYTHON"], warehouse, stop)
    state = start_thread(spark, row["thread"], SPARK_VIEW)
    verdicts = []
    try:
        for run in range(RUNS):
            table = f"hc.pin.t_{name.replace('-', '_')}_{mode}_{run}"
            create_target(spark, table, mode)
            try:
                merge(spark, functions, row["source"], source, table)
                verdicts.append(judge(spark, table))
            except Exception as error:
                verdicts.append({"right": False, "error": " ".join(str(error).split())[:300]})
            spark.sql(f"DROP TABLE {table}")
    finally:
        worked = stop_thread(state)
        flips = stop_writer(writer, stop) if writer is not None else None
    return {
        "right_runs": sum(1 for verdict in verdicts if verdict["right"]),
        "failed_runs": sum(1 for verdict in verdicts if "error" in verdict),
        "thread": worked,
        "other_process_commits": flips,
        "runs": verdicts,
    }


def record_form(spark: Any, name: str, ansi: str) -> dict[str, Any]:
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    table = f"hc.pin.l_{name.replace('-', '_')}_{ansi}"
    create_target(spark, table, "mor")
    try:
        spark.sql(FORMS[name].format(t=table, src=LISTED))
    except Exception as error:
        return {
            "sql": FORMS[name],
            "answer": {"class": type(error).__name__, "message": first_line(error)},
        }
    stored = spark.sql(
        f"SELECT count(*) AS n, sum(CASE WHEN s LIKE 'upd-%' THEN 1 ELSE 0 END) AS updated, "
        f"sum(CASE WHEN s LIKE 'new-%' THEN 1 ELSE 0 END) AS inserted FROM {table}"
    ).collect()[0]
    return {
        "sql": FORMS[name],
        "answer": {"rows": stored[0], "updated": stored[1], "inserted": stored[2]},
    }


def main(target: Path, parts: list[str]) -> int:
    recorded: dict[str, Any] = {
        "engine": "spark 4.1.2 + iceberg-spark-runtime-4.1_2.13 1.11.0",
        "runs": RUNS,
        "rows": {},
        "forms": {},
    }
    if parts:
        recorded = json.loads(target.read_text())
    wanted = parts or ["rows", "forms"]
    root = Path(tempfile.mkdtemp(prefix="merge-source-pinned-"))
    try:
        warehouse = root / "warehouse"
        spark = session(warehouse)
        spark.sparkContext.setLogLevel("ERROR")
        seed(spark, SPARK_VIEW)
        for name in ROWS if "rows" in wanted else []:
            for mode in MODES:
                entry = record_row(spark, warehouse, name, mode)
                recorded["rows"][f"{name}|{mode}"] = entry
                print(name, mode, entry["right_runs"], "of", RUNS, entry["thread"], flush=True)
        for name in FORMS if "forms" in wanted else []:
            for ansi in ("true", "false"):
                entry = record_form(spark, name, ansi)
                recorded["forms"][f"{name}|ansi={ansi}"] = entry
                print(name, ansi, entry["answer"], flush=True)
        spark.stop()
    finally:
        shutil.rmtree(root, ignore_errors=True)
    target.write_text(json.dumps(recorded, indent=1))
    answered = all(
        entry["right_runs"] + entry["failed_runs"] == RUNS for entry in recorded["rows"].values()
    )
    return 0 if answered else 1


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1]), sys.argv[2:]))
