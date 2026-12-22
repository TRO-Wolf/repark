from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "writepath"))
from probe_dml import open_repark, open_spark, pin

CELLS = {
    "count_all": "SELECT count(*) FROM bed",
    "prune_files": "SELECT count(*) FROM bed WHERE id = -1",
    "prune_manifests": "SELECT count(*) FROM bed WHERE p = -1",
}


def time_cell(session: Any, table: Path, text: str, reps: int) -> dict[str, Any]:
    """Time the load and the query together, once before any cache and then again."""
    samples = []
    answer = None
    for _ in range(reps + 1):
        started = time.perf_counter()
        session.read.format("iceberg").load(str(table)).createOrReplaceTempView("bed")
        answer = session.sql(text).collect()[0][0]
        samples.append((time.perf_counter() - started) * 1000)
    first, warm = samples[0], samples[1:]
    return {
        "answer": answer,
        "first_ms": round(first, 1),
        "median_ms": round(statistics.median(warm), 1),
        "spread_ms": round(max(warm) - min(warm), 1),
    }


def main() -> int:
    """Time planning on one synthetic bed and one engine, one cell per process."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("repark", "spark"), required=True)
    parser.add_argument("--cell", choices=tuple(CELLS), required=True)
    parser.add_argument("--bed", type=Path, required=True)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--cpus", type=int, default=16)
    parser.add_argument("--allow-debug", action="store_true")
    args = parser.parse_args()
    cpus = pin(args.cpus)
    warehouse = args.bed.resolve()
    table = warehouse / "ns" / "t"
    files = len(list(table.glob("metadata/synthetic-[0-9]*.avro")))
    debug = None
    if args.engine == "repark":
        session, debug = open_repark(warehouse, args.allow_debug)
    else:
        session = open_spark(warehouse, cpus)
        session.sql("SELECT count(*) FROM range(1000)").collect()
    load = os.getloadavg()[0]
    result = time_cell(session, table, CELLS[args.cell], args.reps)
    session.stop()
    if args.cell != "count_all" and result["answer"] != 0:
        raise SystemExit(f"{args.cell} answered {result['answer']}")
    print(
        json.dumps(
            {
                "engine": args.engine,
                "cell": args.cell,
                "manifests": files,
                "cpus": cpus,
                "debug_assertions": debug,
                "load1": round(load, 2),
                **result,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
