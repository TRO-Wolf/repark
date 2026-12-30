from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import _window_distinct_1_cells as cells
from pyspark.sql import SparkSession
from pyspark.sql import functions as spark_functions
from pyspark.sql.window import Window

ORACLE = Path(__file__).resolve().with_name("window_distinct_1_spark_oracle.json")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--out", type=Path, default=ORACLE)
    arguments = parser.parse_args(argv)
    data = cells.write(arguments.scratch / "data")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("window-distinct-1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(arguments.scratch / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("OFF")
    if session.version != "4.1.2":
        raise SystemExit(f"Spark {session.version} is not the pinned 4.1.2")
    document = {
        "spark": session.version,
        "modes": {
            mode: cells.measure(session, spark_functions, Window, data, mode)
            for mode in cells.ANSI_MODES
        },
    }
    session.stop()
    arguments.out.write_text(
        json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(f"recorded {sum(len(found) for found in document['modes'].values())} cells")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
