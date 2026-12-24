from __future__ import annotations

import argparse
import json
import os
import resource
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

PLAIN = {
    "count": "SELECT count(*) FROM lineitem",
    "sum1": "SELECT sum(l_extendedprice) FROM lineitem",
    "sum4": (
        "SELECT sum(l_extendedprice), sum(l_discount), sum(l_quantity), max(l_shipdate) "
        "FROM lineitem"
    ),
    "decode": (
        "SELECT count(l_quantity), count(l_extendedprice), count(l_discount), "
        "count(l_shipdate) FROM lineitem"
    ),
    "order_point": (
        "SELECT count(*), sum(l_extendedprice) FROM lineitem WHERE l_orderkey = 30000000"
    ),
    "wide_point": "SELECT * FROM lineitem WHERE l_orderkey = 30000000",
}


def cell_texts(queries: Path, wanted: str) -> dict[str, str]:
    """Return the cells to run, with TPC-H Q6 and Q1 read from the query directory."""
    found = dict(PLAIN)
    for number in ("06", "01"):
        found[f"q{number}"] = (queries / f"{number}.sql").read_text().strip().rstrip(";")
    if not wanted:
        return found
    return {name: found[name] for name in wanted.split(",")}


def usage() -> resource.struct_rusage:
    """Return this process's resource usage."""
    return resource.getrusage(resource.RUSAGE_SELF)


def measure(run: Callable[[str], list[Any]], text: str, repeats: int) -> dict[str, Any]:
    """Run one cell once to warm it and then `repeats` times, keeping every sample."""
    rows = run(text)
    samples = []
    for _ in range(repeats):
        before = usage()
        start = time.perf_counter()
        rows = run(text)
        wall = time.perf_counter() - start
        after = usage()
        samples.append(
            {
                "wall": round(wall, 4),
                "user": round(after.ru_utime - before.ru_utime, 3),
                "sys": round(after.ru_stime - before.ru_stime, 3),
                "minflt": after.ru_minflt - before.ru_minflt,
                "nvcsw": after.ru_nvcsw - before.ru_nvcsw,
                "nivcsw": after.ru_nivcsw - before.ru_nivcsw,
            }
        )
    best = min(samples, key=lambda sample: sample["wall"])
    return {
        "samples": samples,
        "best": best,
        "answer": [len(rows), str(rows[0])[:200] if rows else ""],
    }


def duckdb_runner(args: argparse.Namespace) -> Callable[[str], list[Any]]:
    """Return a DuckDB runner over the single Parquet file."""
    import duckdb

    con = duckdb.connect()
    con.execute(f"SET threads = {len(os.sched_getaffinity(0))}")
    source = f"{args.data}/lineitem.parquet"
    con.execute(f"CREATE VIEW lineitem AS SELECT * FROM read_parquet('{source}')")
    return lambda text: con.execute(text).fetchall()


def repark_runner(args: argparse.Namespace) -> Callable[[str], list[Any]]:
    """Return a RePark Spark-door runner over an Iceberg table or the Parquet file."""
    from repark import _native
    from repark.spark import SparkSession

    if bool(_native.__debug_assertions__):
        raise SystemExit("refusing to time a module with debug assertions")
    spark = (
        SparkSession.builder.config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(args.warehouse))
        .getOrCreate()
    )
    if args.source == "iceberg":
        spark.table(args.table).createOrReplaceTempView("lineitem")
    else:
        spark.read.parquet(f"{args.data}/lineitem.parquet").createOrReplaceTempView("lineitem")
    return lambda text: spark.sql(text).collect()


def main() -> int:
    """Print one JSON row per cell, with the load before and after it."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", required=True, choices=["duckdb", "repark"])
    parser.add_argument("--source", default="parquet", choices=["parquet", "iceberg"])
    parser.add_argument("--data", required=True)
    parser.add_argument("--queries", required=True, type=Path)
    parser.add_argument("--warehouse", default="")
    parser.add_argument("--table", default="hc.tpch.lineitem")
    parser.add_argument("--cells", default="")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--label", default="")
    args = parser.parse_args()
    run = duckdb_runner(args) if args.engine == "duckdb" else repark_runner(args)
    for name, text in cell_texts(args.queries, args.cells).items():
        load = os.getloadavg()[0]
        try:
            result = measure(run, text, args.repeats)
        except Exception as error:
            result = {"error": f"{type(error).__name__}: {str(error)[:300]}"}
        row = {
            "label": args.label,
            "engine": args.engine,
            "source": args.source,
            "table": args.table if args.source == "iceberg" else "parquet",
            "cpus": len(os.sched_getaffinity(0)),
            "cell": name,
            "load1": round(load, 2),
            "load1_after": round(os.getloadavg()[0], 2),
            "maxrss_kb": usage().ru_maxrss,
            **result,
        }
        print(json.dumps(row), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
