from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

import _spark_door_null_placement_1_cells as cells
from pyspark.sql import SparkSession

HERE = Path(__file__).resolve().parent
ORACLE = HERE / "spark_door_null_placement_1_spark_oracle.json"


def main() -> int:
    scratch = Path(tempfile.mkdtemp(prefix="spark-door-null-placement-"))
    warehouse = scratch / "wh"
    session = (
        SparkSession.builder.master("local[2]")
        .appName("spark-door-null-placement-1")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(warehouse))
        .config("spark.sql.warehouse.dir", str(scratch / "session"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    if session.version != "4.1.2":
        raise SystemExit(f"Spark {session.version} is not the pinned 4.1.2")
    answers = cells.all_cells(session, warehouse)
    session.stop()
    ORACLE.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"recorded {len(answers)} cells into {ORACLE.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
