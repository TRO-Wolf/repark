from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

import _fexpr_decimal_store_1_cells as cells
from pyspark.sql import SparkSession, functions

CATALOGS = {"true": "fdson", "false": "fdsoff"}


def main(target: Path) -> None:
    with tempfile.TemporaryDirectory() as root:
        builder = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
        )
        for catalog in CATALOGS.values():
            builder = (
                builder.config(
                    f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog"
                )
                .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
                .config(f"spark.sql.catalog.{catalog}.warehouse", str(Path(root) / catalog))
            )
        session = builder.getOrCreate()
        session.sparkContext.setLogLevel("ERROR")
        recorded = {"spark": session.version, "cells": {}, "tables": {}}
        for mode, catalog in CATALOGS.items():
            session.conf.set("spark.sql.ansi.enabled", mode)
            recorded["cells"][mode] = {}
            recorded["tables"][mode] = {}
            for part in cells.PARTS:
                found, tables = cells.measure(session, functions, catalog, (part,))
                recorded["cells"][mode][part] = found
                recorded["tables"][mode][part] = tables
                print(f"ansi={mode} {part}: {len(found)} cells, {len(tables)} tables", flush=True)
    target.write_text(json.dumps(recorded, indent=0, sort_keys=True) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
