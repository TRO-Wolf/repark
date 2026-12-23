from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

import _fexpr_decimal_literal_1_cells as cells
from pyspark.sql import SparkSession, functions


def main(target: Path) -> None:
    session = (
        SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    )
    recorded = {"spark": session.version, "cells": {}}
    with tempfile.TemporaryDirectory() as root:
        path = cells.write_frame(Path(root) / "frame.parquet")
        for mode in ("true", "false"):
            session.conf.set("spark.sql.ansi.enabled", mode)
            recorded["cells"][mode] = cells.measure(session, functions, path)
    target.write_text(json.dumps(recorded, indent=0, sort_keys=True) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
