from __future__ import annotations

import json
import sys
from pathlib import Path

from _ice_held_frame_snapshot_1b_cells import Cells1b
from _ice_held_frame_snapshot_1b_d1_cells import CellsD1
from pyspark.sql import SparkSession, functions

EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
FIXTURE = Path(__file__).with_name("ice_held_frame_snapshot_1b_spark_oracle.json")
FIXTURE_D1 = Path(__file__).with_name("ice_held_frame_snapshot_1b_d1_spark_oracle.json")


def main(jar: str, warehouse: str, delta: bool) -> None:
    found = {}
    for ansi in ("true", "false"):
        session = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", jar)
            .config("spark.sql.extensions", EXTENSIONS)
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.catalog.lc", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lc.type", "hadoop")
            .config("spark.sql.catalog.lc.warehouse", warehouse + "/" + ansi)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", ansi)
            .getOrCreate()
        )
        session.sparkContext.setLogLevel("ERROR")
        found[ansi] = (CellsD1 if delta else Cells1b)(session, functions).run()
        session.stop()
    (FIXTURE_D1 if delta else FIXTURE).write_text(
        json.dumps(found, indent=1, sort_keys=True) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3:] == ["d1"])
