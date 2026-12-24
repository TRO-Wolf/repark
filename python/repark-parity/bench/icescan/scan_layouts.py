from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

LAYOUTS = {
    "l16": {},
    "l1": {"write.target-file-size-bytes": str(8 << 30)},
    "l1000": {"write.target-file-size-bytes": str(2900 * 1024)},
    "l20000": {"write.target-file-size-bytes": str(216 * 1024)},
}
DELETES = {
    "pos": ("2", "merge-on-read", "DELETE FROM {t} WHERE l_orderkey % 100 = 7"),
    "dv": ("3", "merge-on-read", "DELETE FROM {t} WHERE l_orderkey % 100 = 7"),
    "eq": ("2", "merge-on-read", None),
}


def open_session(warehouse: Path) -> Any:
    """Open a Spark-door session on a hadoop catalog in the warehouse."""
    from repark.spark import SparkSession

    return (
        SparkSession.builder.config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )


def properties(settings: dict[str, str]) -> str:
    """Render table properties as a TBLPROPERTIES clause."""
    if not settings:
        return ""
    pairs = ", ".join(f"'{key}'='{value}'" for key, value in settings.items())
    return f"TBLPROPERTIES ({pairs})"


def file_count(warehouse: Path, namespace: str) -> int:
    """Count the data files of one layout's table."""
    return len(list((warehouse / namespace / "lineitem" / "data").rglob("*.parquet")))


def make_layout(spark: Any, warehouse: Path, name: str, rows: str) -> dict[str, Any]:
    """Create one layout's table from the source view and report its files."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS hc.{name}").collect()
    started = time.perf_counter()
    clause = properties(LAYOUTS[name])
    spark.sql(
        f"CREATE TABLE hc.{name}.lineitem USING iceberg {clause} AS SELECT * FROM {rows}"
    ).collect()
    return {
        "layout": name,
        "seconds": round(time.perf_counter() - started, 1),
        "files": file_count(warehouse, name),
        "cpus": len(os.sched_getaffinity(0)),
    }


def make_deletes(spark: Any, warehouse: Path, kind: str, rows: str) -> dict[str, Any]:
    """Create a merge-on-read copy of the rows and delete one percent of them."""
    version, mode, statement = DELETES[kind]
    name = f"mor_{kind}"
    settings = {"format-version": version, "write.delete.mode": mode}
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS hc.{name}").collect()
    clause = properties(settings)
    spark.sql(
        f"CREATE TABLE hc.{name}.lineitem USING iceberg {clause} AS SELECT * FROM {rows}"
    ).collect()
    started = time.perf_counter()
    if statement is not None:
        spark.sql(statement.format(t=f"hc.{name}.lineitem")).collect()
    remaining = spark.sql(f"SELECT count(*) FROM hc.{name}.lineitem").collect()[0][0]
    return {
        "layout": name,
        "delete_seconds": round(time.perf_counter() - started, 1),
        "files": file_count(warehouse, name),
        "rows": remaining,
    }


def main() -> int:
    """Write the chosen layouts of the TPC-H lineitem rows into the warehouse."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", type=Path, required=True)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--layouts", default="l16")
    parser.add_argument("--deletes", default="")
    args = parser.parse_args()
    spark = open_session(args.warehouse.resolve())
    spark.read.parquet(str(args.data / "lineitem.parquet")).createOrReplaceTempView("src_lineitem")
    for name in filter(None, args.layouts.split(",")):
        print(json.dumps(make_layout(spark, args.warehouse, name, "src_lineitem")), flush=True)
    for kind in filter(None, args.deletes.split(",")):
        print(json.dumps(make_deletes(spark, args.warehouse, kind, "hc.l16.lineitem")), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
