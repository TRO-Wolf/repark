from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

from _dataframe_alias_session_names_cases import (
    KINDS,
    STAGES,
    card_probe,
    cleanup,
    name_beside_alias,
    two_frames_one_thread,
    two_frames_two_threads,
)

FIXTURE = Path(__file__).with_name("dataframe_alias_session_names_spark.json")


def open_spark(root: Path) -> tuple[Any, bool]:
    from pyspark.sql import SparkSession

    prior = SparkSession.getActiveSession()
    if prior is not None:
        spark = prior
    else:
        spark = (
            SparkSession.builder.master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", str(root / "warehouse"))
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.hc.type", "hadoop")
    spark.conf.set("spark.sql.catalog.hc.warehouse", str(root / "hc"))
    return spark, prior is None


def main(target: Path) -> int:
    from pyspark.sql import functions

    root = Path(tempfile.mkdtemp(prefix="dataframe-alias-session-names-"))
    spark, owned = open_spark(root)
    try:
        recorded: dict[str, Any] = {
            "engine": f"spark {spark.version} + iceberg-spark-runtime-4.1_2.13 1.11.0",
            "settings": "defaults, local[2]",
        }
        for label, run in (
            ("card_probe", card_probe),
            ("two_frames_one_thread", two_frames_one_thread),
            ("two_frames_two_threads", two_frames_two_threads),
        ):
            recorded[label] = run(spark, functions)
            cleanup(spark)
            for leftover in ("p", "q", "x"):
                spark.catalog.dropTempView(leftover)
        names: dict[str, Any] = {}
        for kind in KINDS:
            for stage in STAGES:
                names[f"{kind}|{stage}"] = name_beside_alias(spark, functions, kind, stage, True)
                cleanup(spark)
        recorded["names"] = names
    finally:
        if owned:
            spark.stop()
        shutil.rmtree(root, ignore_errors=True)
    target.write_text(json.dumps(recorded, indent=1, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]) if len(sys.argv) > 1 else FIXTURE))
