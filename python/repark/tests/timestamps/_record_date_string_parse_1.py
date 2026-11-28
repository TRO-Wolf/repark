from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from pathlib import Path

EAST = "'2024-01-01T03:04:05.123456+05:30'"
WEST = "'2024-01-01T23:30:00-08:00'"
NY, LA, KOLKATA, UTC = "America/New_York", "America/Los_Angeles", "Asia/Kolkata", "UTC"
FORMS = {
    "cast": "CAST({t} AS DATE)",
    "try_cast": "TRY_CAST({t} AS DATE)",
    "to_date": "to_date({t})",
    "year": "CAST(year({t}) AS STRING)",
}


def _row_cells() -> dict[str, tuple[str, str, str, str]]:
    texts = {
        "d1_east": ("TARGET", EAST, [UTC, LA, KOLKATA]),
        "d2_west": ("TARGET", WEST, [NY]),
        "d3_hhmm": ("TARGET", "'2024-06-15 12:34'", [UTC]),
        "d3_padded": ("TARGET", "'  2024-06-15  '", [UTC]),
        "d3_one_digit": ("TARGET", "'2024-6-5'", [UTC]),
        "d3_year_month": ("TARGET", "'2024-02'", [UTC]),
        "d3_y10000": ("TARGET", "'10000-01-01'", [UTC]),
        "d4_bad": ("TARGET", "'bad'", [UTC]),
        "d4_feb30": ("TARGET", "'2024-02-30'", [UTC]),
        "d5_lower_t": ("TARGET", "'2024-06-15t12:00:00'", [UTC]),
        "d5_compact": ("TARGET", "'20240615'", [UTC]),
        "protected_plain": ("PROTECTED", "'2024-06-15'", [UTC, KOLKATA]),
    }
    cells = {}
    for key, (kind, text, zones) in texts.items():
        for zone in zones:
            for ansi in ("false", "true"):
                for form, spell in FORMS.items():
                    cells[f"{key}|{zone}|{ansi}|{form}|column"] = (
                        kind,
                        zone,
                        ansi,
                        f"SELECT CAST({spell.format(t='s')} AS STRING) "
                        f"FROM VALUES ({text}) AS v(s)",
                    )
                    if (
                        key in ("d1_east", "d2_west", "d3_hhmm", "protected_plain")
                        or form == "try_cast"
                    ):
                        cells[f"{key}|{zone}|{ansi}|{form}|literal"] = (
                            kind,
                            zone,
                            ansi,
                            f"SELECT CAST({spell.format(t=text)} AS STRING)",
                        )
    for ansi in ("false", "true"):
        cells[f"d6_offset_filter|{UTC}|{ansi}"] = (
            "TARGET",
            UTC,
            ansi,
            "SELECT CAST(count(*) AS STRING) FROM VALUES (DATE'2024-01-01') AS v(d) WHERE d = "
            + EAST,
        )
        cells[f"d7_time_filter|{UTC}|{ansi}"] = (
            "TARGET",
            UTC,
            ansi,
            "SELECT CAST(count(*) AS STRING) FROM VALUES (DATE'2024-06-15') AS v(d) "
            "WHERE d = '2024-06-15 10:00'",
        )
        cells[f"protected_plain_filter|{UTC}|{ansi}"] = (
            "PROTECTED",
            UTC,
            ansi,
            "SELECT CAST(count(*) AS STRING) FROM VALUES (DATE'2024-06-15') AS v(d) "
            "WHERE d = '2024-06-15'",
        )
        cells[f"protected_date_part_east|{UTC}|{ansi}"] = (
            "PROTECTED",
            UTC,
            ansi,
            f"SELECT CAST(date_part('year', {EAST}) AS STRING)",
        )
    return cells


def _schema_cells() -> dict[str, tuple[str, str, str, str]]:
    cells = {}
    for ansi in ("false", "true"):
        cells[f"d8_column_cast|{UTC}|{ansi}"] = (
            "PROTECTED",
            UTC,
            ansi,
            "SELECT CAST(s AS DATE) AS d FROM (SELECT '2024-06-15' AS s) AS v",
        )
        cells[f"d8_column_year|{UTC}|{ansi}"] = (
            "PROTECTED",
            UTC,
            ansi,
            "SELECT year(s) AS y FROM (SELECT '2024-06-15' AS s) AS v",
        )
    return cells


def _store_cells() -> dict[str, tuple[str, str, str, str]]:
    return {
        f"store_east|{LA}|false": (
            "TARGET",
            LA,
            "false",
            f"SELECT 0 AS id, CAST(s AS DATE) AS d FROM (SELECT {EAST} AS s) AS v",
        ),
        f"store_hhmm|{UTC}|true": (
            "TARGET",
            UTC,
            "true",
            "SELECT 0 AS id, CAST(s AS DATE) AS d FROM (SELECT '2024-06-15 12:34' AS s) AS v",
        ),
        f"store_plain|{UTC}|false": (
            "PROTECTED",
            UTC,
            "false",
            "SELECT 0 AS id, CAST(s AS DATE) AS d FROM (SELECT '2024-06-15' AS s) AS v",
        ),
    }


def _tag(exc: BaseException) -> str:
    found = re.search(r"\[([A-Z][A-Z0-9_]+)", str(exc))
    return "ERR:" + (found.group(1) if found else type(exc).__name__)


def main() -> None:
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp()
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config("spark.sql.catalog.sc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sc.type", "hadoop")
        .config("spark.sql.catalog.sc.warehouse", warehouse)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    out: dict[str, dict[str, object]] = {}
    for shape, cells in (
        ("rows", _row_cells()),
        ("schema", _schema_cells()),
        ("store", _store_cells()),
    ):
        for name, (kind, zone, ansi, sql) in cells.items():
            spark.conf.set("spark.sql.session.timeZone", zone)
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            cell: dict[str, object] = {
                "kind": kind,
                "zone": zone,
                "ansi": ansi,
                "shape": shape,
                "sql": sql,
            }
            try:
                if shape == "rows":
                    cell["spark"] = [row[0] for row in spark.sql(sql).collect()]
                elif shape == "schema":
                    field = spark.sql(sql).schema.fields[0]
                    cell["spark"] = [field.dataType.simpleString(), field.nullable]
                else:
                    spark.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
                    spark.sql("DROP TABLE IF EXISTS sc.ns.t")
                    spark.sql("CREATE TABLE sc.ns.t (id INT, d DATE) USING iceberg")
                    spark.sql(f"INSERT INTO sc.ns.t {sql}")
                    cell["spark"] = [
                        row[0]
                        for row in spark.sql("SELECT CAST(d AS STRING) FROM sc.ns.t").collect()
                    ]
            except Exception as exc:
                cell["spark"] = _tag(exc)
            out[name] = cell
    spark.stop()
    oracle = {
        "oracle": "PySpark 4.1.2 + iceberg-spark-runtime-4.1_2.13:1.11.0, local[2]",
        "cells": out,
    }
    Path(sys.argv[1]).write_text(
        json.dumps(oracle, indent=1, sort_keys=True) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
