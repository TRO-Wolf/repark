from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

import _merge_source_null_order_1_cells as cells
from pyspark.sql import SparkSession, functions

HERE = Path(__file__).resolve().parent
ORACLE = HERE / "merge_source_null_order_1_spark_oracle.json"


def main() -> int:
    scratch = Path(tempfile.mkdtemp(prefix="merge-source-null-order-"))
    session = (
        SparkSession.builder.master("local[2]")
        .appName("merge-source-null-order-1")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(scratch / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    if session.version != "4.1.2":
        raise SystemExit(f"Spark {session.version} is not the pinned 4.1.2")
    answers = cells.all_cells(session, functions)
    session.stop()
    ORACLE.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"recorded {len(answers)} cells into {ORACLE.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
