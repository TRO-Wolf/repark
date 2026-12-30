from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _date_timestamp_class_1_cells import cells

from repark_parity.scoreboard.encoding import read_records
from repark_parity.scoreboard.grid import write_cells

ORACLE_FILE = Path(__file__).with_name("date_timestamp_class_1_spark_oracle.jsonl.gz")


def main() -> None:
    chosen = cells()
    with tempfile.TemporaryDirectory(dir=os.environ["SCOREBOARD_OUTPUT_ROOT"]) as scratch:
        cases = Path(scratch) / "cases.jsonl"
        write_cells(cases, chosen)
        destination = Path(scratch) / "run"
        command = [sys.executable, "-m", "repark_parity.scoreboard", "record"]
        subprocess.run([*command, str(cases), str(destination)], check=True)
        answers = read_records(destination / "spark.jsonl")
    with gzip.open(ORACLE_FILE, "wt", encoding="utf-8") as handle:
        for cell in chosen:
            row = {"cell": cell, "spark": answers[cell["id"]]}
            handle.write(json.dumps(row, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
