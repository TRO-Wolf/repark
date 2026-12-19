"""Compare standard GROUPING SETS reads and persisted Iceberg rows against local Spark."""

from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

CASES = {
    "control": "SELECT k AS a, v, grouping_id() AS g, count(*) AS n FROM hc.ns.u "
    "GROUP BY GROUPING SETS ((k), (v))",
    "equal_keys": "SELECT nvl(k, 0) AS a, v, count(*) AS n FROM hc.ns.u "
    "GROUP BY GROUPING SETS ((nvl(k, 0)), (v), (coalesce(k, 0)))",
    "alias_key": "SELECT k AS a, v, grouping_id() AS g, count(*) AS n FROM hc.ns.u "
    "GROUP BY GROUPING SETS ((k), (v), (a))",
}
CATALOG = "org.apache.iceberg.spark.SparkCatalog"
SEED = "(1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)"


def configure(builder: Any, name: str, warehouse: Path) -> Any:
    """Bind a private local Iceberg catalog."""
    key = f"spark.sql.catalog.{name}"
    return (
        builder.config(key, CATALOG)
        .config(f"{key}.type", "hadoop")
        .config(f"{key}.warehouse", str(warehouse))
        .config(f"{key}.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )


def read_rows(session: Any, sql: str) -> list[tuple[Any, ...]]:
    """Compare bags, preserving duplicate and null rows."""
    return sorted((tuple(row) for row in session.sql(sql).collect()), key=repr)


def seed(session: Any) -> None:
    """Create the same five rows independently for each engine."""
    session.sql("CREATE NAMESPACE hc.ns").collect()
    session.sql("CREATE TABLE hc.ns.u (k INT, v INT) USING iceberg").collect()
    session.sql(f"INSERT INTO hc.ns.u VALUES {SEED}").collect()


def measure(spark: Any, candidate: Any) -> int:
    """Use Spark to read both sets of committed tables and emit one JSON line per case."""
    for session in (spark, candidate):
        seed(session)
    if read_rows(spark, "SELECT * FROM hc.ns.u") != read_rows(spark, "SELECT * FROM rp.ns.u"):
        raise ValueError("Source tables disagree")
    differences = 0
    for ansi in ("true", "false"):
        for session in (spark, candidate):
            session.conf.set("spark.sql.ansi.enabled", ansi)
            if str(session.conf.get("spark.sql.ansi.enabled")).lower() != ansi:
                raise ValueError("ANSI setting did not take effect")
        for case, query in CASES.items():
            for operation in ("select", "insert", "ctas"):
                if operation == "select":
                    expected = read_rows(spark, query)
                    actual = read_rows(candidate, query)
                else:
                    table = f"ns.{case}_{operation}_{ansi}"
                    prefix = f"CREATE TABLE hc.{table} USING iceberg AS"
                    if operation == "insert":
                        extra = "" if case == "equal_keys" else "g BIGINT,"
                        columns = f"a INT, v INT, {extra} n BIGINT"
                        for session in (spark, candidate):
                            session.sql(
                                f"CREATE TABLE hc.{table} ({columns}) USING iceberg"
                            ).collect()
                        prefix = f"INSERT INTO hc.{table}"
                    for session in (spark, candidate):
                        session.sql(f"{prefix} {query}").collect()
                    expected = read_rows(spark, f"SELECT * FROM hc.{table}")
                    actual = read_rows(spark, f"SELECT * FROM rp.{table}")
                verdict = "equal" if actual == expected else "different"
                print(
                    json.dumps(
                        {
                            "case": case,
                            "ansi": ansi,
                            "operation": operation,
                            "verdict": verdict,
                            "spark": expected,
                            "repark": actual,
                        }
                    ),
                    flush=True,
                )
                differences += actual != expected
    return differences


def run() -> int:
    """Run only on disposable tables. A difference returns one and any error aborts."""
    from pyspark.sql import SparkSession

    from repark.spark import SparkSession as ReparkSession

    jar = Path(os.environ["SPARK_ICEBERG_JAR"]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="grouping-sets-") as directory:
        root = Path(directory)
        builder = (
            SparkSession.builder.master("local[2]")
            .appName("repark-grouping-sets")
            .config("spark.jars", str(jar))
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.warehouse.dir", str(root / "default"))
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
        )
        builder = configure(builder, "hc", root / "reference")
        spark = configure(builder, "rp", root / "observed").getOrCreate()
        try:
            candidate = configure(ReparkSession.builder, "hc", root / "observed").getOrCreate()
            try:
                return int(measure(spark, candidate) != 0)
            finally:
                candidate.stop()
        finally:
            spark.stop()


def main() -> int:
    """Report an incomplete run separately from a completed mismatch."""
    try:
        return run()
    except Exception:
        logging.exception("Incomplete comparison")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
