from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from _spark_numbers_kit_1 import ANSI_MODES, CATALOG, Cell, answer, prepare, role
from _spark_numbers_part_a_1 import part_a_cells
from _spark_numbers_part_b_1 import part_b_cells

FIXTURE = Path(__file__).resolve().parent / "spark_numbers_wrong_values_1_spark_oracle.json"
__all__ = ["ANSI_MODES", "CATALOG", "FIXTURE", "cells", "measure", "role"]


def cells() -> list[Cell]:
    return part_a_cells() + part_b_cells()


def measure(session: Any, functions: Any, root: Path, ansi: str) -> dict[str, dict[str, Any]]:
    context = prepare(session, functions, root, ansi)
    return {cell.key: answer(context, cell) for cell in cells() if role(cell, ansi)}


def record(path: Path, scratch: Path, jar: str) -> None:
    from pyspark.sql import SparkSession, functions

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", jar)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(scratch / "warehouse"))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    document = {
        "spark": session.version,
        "settings": {
            "master": "local[1]",
            "spark.ui.enabled": "false",
            "spark.jars": Path(jar).name,
            "spark.sql.extensions": "IcebergSparkSessionExtensions",
            f"spark.sql.catalog.{CATALOG}.type": "hadoop",
            "spark.sql.ansi.enabled": "set per pass",
            "spark.sql.jsonGenerator.ignoreNullFields": "set to false by the cells that name it",
        },
        "modes": {ansi: measure(session, functions, scratch, ansi) for ansi in ANSI_MODES},
    }
    session.stop()
    path.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=FIXTURE)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--jar", required=True)
    arguments = parser.parse_args(argv)
    record(arguments.out, arguments.scratch, arguments.jar)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
