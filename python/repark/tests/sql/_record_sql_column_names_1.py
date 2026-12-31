from __future__ import annotations

import datetime
import json
import os
import sys
import tempfile
from pathlib import Path

import _sql_column_names_1_cells as cells
from pyspark.sql import SparkSession

ORACLE = Path(__file__).resolve().parent / "sql_column_names_1_spark_oracle.json"


def main() -> int:
    scratch = Path(tempfile.mkdtemp(prefix="sql-column-names-"))
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("sql-column-names-1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.warehouse.dir", str(scratch / "session"))
    )
    for key, value in cells.catalog_settings(scratch / "wh").items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    if session.version != "4.1.2":
        raise SystemExit(f"Spark {session.version} is not the pinned 4.1.2")
    document = {
        "spark": session.version,
        "recorded": datetime.date.today().isoformat(),
        "cells": cells.measure(session),
        "writes": cells.measure_writes(session),
        "round_trips": cells.measure_round_trips(session),
    }
    session.stop()
    ORACLE.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"recorded {len(document['cells'])} statements into {ORACLE.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
