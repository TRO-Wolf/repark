from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from _local_lost_file_cells import run  # noqa: E402

ORACLE = HERE / "local_lost_file_spark_oracle.json"


def main() -> int:
    from pyspark.sql import SparkSession

    catalog = "spark.sql.catalog.lost"
    with tempfile.TemporaryDirectory() as warehouse:
        session = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{catalog}.type", "hadoop")
            .config(f"{catalog}.warehouse", warehouse)
            .config(f"{catalog}.cache-enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cells = run(session, "lost", "ns")
        session.stop()
    text = json.dumps(cells, indent=1, sort_keys=True) + "\n"
    if "--rewrite" in sys.argv:
        ORACLE.write_text(text, encoding="utf-8")
        return 0
    if ORACLE.read_text(encoding="utf-8") != text:
        sys.stdout.write(text)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
