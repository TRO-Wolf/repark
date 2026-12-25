from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

from _merge_source_once_cases import CASES, MOR, judge, prepare

RUNS = int(os.environ.get("MERGE_SOURCE_ONCE_RUNS", "20"))
SOURCE = "hc.db.src"


def session(warehouse: Path, ansi: str) -> Any:
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.ui.enabled", "false")
        .config("spark.sql.ansi.enabled", ansi)
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )


def seed(spark: Any) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
    spark.sql(
        f"CREATE TABLE {SOURCE} (id INT, k INT, s STRING) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')"
    )
    for part in range(16):
        spark.sql(
            f"INSERT INTO {SOURCE} SELECT CAST(id AS INT), CAST(id % 7 AS INT), "
            f"concat('s', CAST(id AS STRING)) FROM range({part * 200}, {part * 200 + 200})"
        )


def record_case(spark: Any, name: str, case: dict[str, Any]) -> list[dict[str, Any]]:
    prepare(spark, case, SOURCE)
    runs = []
    for run in range(RUNS):
        table = f"hc.db.t_{name.replace('-', '_')}_{run}"
        spark.sql(
            f"CREATE TABLE {table} (id INT, k INT, s STRING) USING iceberg "
            f"TBLPROPERTIES ('format-version'='2', {MOR})"
        )
        spark.sql(f"INSERT INTO {table} SELECT id, k, 'old' FROM {SOURCE} WHERE {case['seed']}")
        before = spark.sql(f"SELECT count(*) FROM {table}").collect()[0][0]
        spark.sql(case["sql"].format(t=table, src=SOURCE))
        runs.append(judge(spark, table, case, before))
        spark.sql(f"DROP TABLE {table}")
    return runs


def main(target: Path, names: list[str]) -> int:
    recorded: dict[str, Any] = {
        "engine": "spark 4.1.2 + iceberg-spark-runtime-4.1_2.13 1.11.0",
        "target": "merge-on-read, format-version 2",
        "runs": RUNS,
        "cases": {},
    }
    if names:
        recorded = json.loads(target.read_text())
    wanted = {name: CASES[name] for name in names} if names else CASES
    for ansi in ("true", "false"):
        warehouse = Path(tempfile.mkdtemp(prefix="merge-source-once-"))
        try:
            spark = session(warehouse, ansi)
            spark.sparkContext.setLogLevel("ERROR")
            seed(spark)
            for name, case in wanted.items():
                runs = record_case(spark, name, case)
                right = sum(1 for verdict in runs if verdict["right"])
                recorded["cases"][f"{name}|ansi={ansi}"] = {
                    "sql": case["sql"],
                    "right_runs": right,
                    "runs": runs,
                }
                print(name, ansi, right, "of", RUNS, flush=True)
            spark.stop()
        finally:
            shutil.rmtree(warehouse, ignore_errors=True)
    target.write_text(json.dumps(recorded, indent=1))
    return 0 if all(entry["right_runs"] == RUNS for entry in recorded["cases"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1]), sys.argv[2:]))
