from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

import _pre_epoch_day_partition_1_cells as cells
from pyspark.sql import SparkSession

HERE = Path(__file__).resolve().parent
FIXTURE = HERE.parent / "fixtures" / "pre_epoch_day_partition_1"
ORACLE = HERE / "pre_epoch_day_partition_1_oracle.json"


def main() -> int:
    scratch = Path(tempfile.mkdtemp(prefix="pre-epoch-day-"))
    cells.stage_fixture(FIXTURE)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("pre-epoch-day-partition-1")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(scratch / "wh"))
        .config(f"spark.sql.catalog.{cells.OLD_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.OLD_CATALOG}.type", "hadoop")
        .config(
            f"spark.sql.catalog.{cells.OLD_CATALOG}.warehouse", str(cells.FIXTURE_ROOT / "wh")
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    if session.version != "4.1.2":
        raise SystemExit(f"Spark {session.version} is not the pinned 4.1.2")
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {cells.CATALOG}.db").collect()
    answers: dict[str, object] = {}
    answers.update(cells.partition_cells(session))
    answers.update(cells.old_value_cells(session, {}, register=False))
    answers.update(cells.dml_cells(session))
    answers.update(cells.decimal_cells(session, cells.write_decimal_sources(scratch / "src")))
    session.stop()
    ORACLE.write_text(json.dumps(answers, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"recorded {len(answers)} cells into {ORACLE.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
