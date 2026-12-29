from __future__ import annotations

import datetime
import json
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

ORACLE_PATH: Path = Path(__file__).with_name("ntz_instant_constant_1_spark_oracle.json")
NY = "America/New_York"
UTC = "UTC"
INSTANTS: list[datetime.datetime | None] = [
    datetime.datetime(2024, 11, 3, 4, 0, 0),
    datetime.datetime(2024, 11, 3, 5, 30, 0),
    datetime.datetime(2024, 11, 3, 6, 0, 0),
    datetime.datetime(2024, 11, 3, 6, 30, 0),
    datetime.datetime(2024, 11, 3, 8, 0, 0),
    datetime.datetime(2024, 11, 3, 10, 59, 59),
    datetime.datetime(2024, 11, 3, 11, 0, 0),
    datetime.datetime(2024, 3, 10, 7, 30, 0),
    datetime.datetime(2024, 1, 15, 13, 0, 0),
    None,
]
WALLS: list[str | None] = [
    "2024-11-03 00:00:00",
    "2024-11-03 01:30:00",
    "2024-11-03 01:00:00",
    "2024-11-03 01:30:00",
    "2024-11-03 03:00:00",
    "2024-11-03 05:59:59",
    "2024-11-03 06:00:00",
    "2024-03-10 03:30:00",
    "2024-01-15 08:00:00",
    None,
]
AT_UTC = "TIMESTAMP '2024-11-03 06:00:00 UTC'"
AT_OFFSET = "TIMESTAMP '2024-11-03 11:00:00+05:30'"
OV1 = "TIMESTAMP_LTZ '2024-11-03 05:30:00 UTC'"
OV2 = "TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC'"
ORD = "TIMESTAMP_LTZ '2024-01-15 13:00:00 UTC'"
W = "CAST(l AS TIMESTAMP)"
SUB = f"(SELECT id, {W} AS w FROM src) x"
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")
READS: dict[str, tuple[str, str]] = {
    "kw_where_utc": ("sql", f"SELECT id FROM src WHERE l >= {AT_UTC}"),
    "kw_where_offset": ("sql", f"SELECT id FROM src WHERE l < {AT_OFFSET}"),
    "kw_where_wall_column": ("sql", f"SELECT id FROM src WHERE n >= {AT_UTC}"),
    "kw_projected": ("sql", f"SELECT id, l >= {AT_UTC} AS e FROM src"),
    "kw_types": ("sql", f"SELECT {AT_UTC} AS v, {AT_OFFSET} AS w"),
    "kw_wall_kept": ("sql", "SELECT TIMESTAMP '2024-11-03 06:00:00' AS v"),
    "kw_expr_filter": ("expr", f"l >= {AT_UTC}"),
    "kw_string_filter": ("string", f"l >= {AT_UTC}"),
    "kw_bad_zone": ("sql", "SELECT TIMESTAMP '2024-11-03 06:00:00 Foo/Bar' AS v"),
    "kw_bad_zone_filter": (
        "sql",
        "SELECT id FROM src WHERE l >= TIMESTAMP '2024-11-03 06:00:00 Foo/Bar'",
    ),
    "kw_bad_text": ("sql", "SELECT TIMESTAMP 'abc' AS v"),
    "cast_eq": ("sql", f"SELECT id FROM src WHERE {W} = {OV1}"),
    "cast_ge_flipped": ("sql", f"SELECT id FROM src WHERE {OV1} >= {W}"),
    "cast_in_one": ("sql", f"SELECT id FROM src WHERE {W} IN ({OV1})"),
    "cast_in_two": ("sql", f"SELECT id FROM src WHERE {W} IN ({OV1}, {ORD})"),
    "cast_between": ("sql", f"SELECT id FROM src WHERE {W} BETWEEN {OV1} AND {OV2}"),
    "cast_projected": ("sql", f"SELECT id, {W} = {OV1} AS e FROM src"),
    "cast_projected_between": ("sql", f"SELECT id, {W} BETWEEN {OV1} AND {OV2} AS e FROM src"),
    "cast_aggregate_filter": (
        "sql",
        f"SELECT count(*) FILTER (WHERE {W} BETWEEN {OV1} AND {OV2}) AS c FROM src",
    ),
    "cast_twice": ("sql", f"SELECT id FROM src WHERE CAST({W} AS TIMESTAMP) = {OV1}"),
    "cast_to_ltz": (
        "sql",
        f"SELECT id FROM src WHERE {W} = to_timestamp_ltz('2024-11-03 05:30:00 UTC')",
    ),
    "sub_where": ("sql", f"SELECT id FROM {SUB} WHERE w = {OV1}"),
    "sub_where_between": ("sql", f"SELECT id FROM {SUB} WHERE w BETWEEN {OV1} AND {OV2}"),
    "cte_where": (
        "sql",
        f"WITH x AS (SELECT id, {W} AS w FROM src) "
        f"SELECT id FROM x WHERE w >= {OV1} AND w <= {OV2}",
    ),
    "sub_projected": ("sql", f"SELECT id, w = {OV1} AS e FROM {SUB}"),
    "sub_projected_twice": ("sql", f"SELECT id, w >= {OV1} AND w <= {OV2} AS e FROM {SUB}"),
}
STORES: dict[str, str] = {
    "kw_delete": f"DELETE FROM sc.ns.d WHERE l >= {AT_UTC}",
    "kw_update": f"UPDATE sc.ns.d SET k = 1 WHERE l < {AT_OFFSET}",
    "kw_merge": (
        "MERGE INTO sc.ns.d t USING (SELECT id FROM src) x "
        f"ON t.id = x.id AND t.l < {AT_UTC} WHEN MATCHED THEN UPDATE SET k = 2"
    ),
    "cast_delete": f"DELETE FROM sc.ns.d WHERE {W} = {OV1}",
    "cast_update": f"UPDATE sc.ns.d SET k = 1 WHERE {W} IN ({OV1})",
    "cast_merge": (
        "MERGE INTO sc.ns.d t USING (SELECT id FROM src) x "
        f"ON t.id = x.id AND CAST(t.l AS TIMESTAMP) >= {OV1} WHEN MATCHED THEN UPDATE SET k = 2"
    ),
}


def _cells() -> dict[str, dict[str, Any]]:
    cells: dict[str, dict[str, Any]] = {}
    for zone in (NY, UTC):
        tag = zone.split("/")[-1].lower()
        for ansi in ("false", "true"):
            for name in READS:
                cells[f"{name}_{tag}_ansi_{ansi}"] = {
                    "group": "read",
                    "name": name,
                    "session": "blt",
                    "zone": zone,
                    "ansi": ansi,
                }
            for name in STORES:
                cells[f"{name}_{tag}_ansi_{ansi}"] = {
                    "group": "store",
                    "name": name,
                    "session": "blt",
                    "zone": zone,
                    "ansi": ansi,
                }
    return cells


CELLS: dict[str, dict[str, Any]] = _cells()


def _plain(value: Any) -> Any:
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    return value


def _shown(frame: Any) -> list[Any]:
    columns: list[str] = []
    for field in frame.schema.fields:
        name = f"`{field.name}`"
        kind = field.dataType.simpleString()
        if kind in ("timestamp", "timestamp_ntz"):
            columns.append(f"CAST({name} AS STRING)")
            if kind == "timestamp":
                columns.append(f"unix_micros({name})")
        else:
            columns.append(name)
    rows = [[_plain(value) for value in row] for row in frame.selectExpr(*columns).collect()]
    return sorted(rows, key=lambda row: [(value is None, str(value)) for value in row])


def _answer(frame: Any) -> list[Any]:
    kinds = [field.dataType.simpleString() for field in frame.schema.fields]
    return [kinds, _shown(frame)]


def _seed(session: Any, work: Path) -> Any:
    import pyarrow as pa
    import pyarrow.parquet as pq

    folder = work / "src"
    folder.mkdir(parents=True, exist_ok=True)
    naive = [None if wall is None else datetime.datetime.fromisoformat(wall) for wall in WALLS]
    table = pa.table(
        {
            "id": pa.array(range(1, len(INSTANTS) + 1), pa.int32()),
            "l": pa.array(INSTANTS, pa.timestamp("us", tz="UTC")),
            "n": pa.array(naive, pa.timestamp("us")),
            "s": pa.array(WALLS, pa.string()),
        }
    )
    pq.write_table(table, folder / "0.parquet")
    frame = session.read.parquet(str(folder))
    frame.createOrReplaceTempView("src")
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    session.sql("DROP TABLE IF EXISTS sc.ns.d")
    return frame


def _read(session: Any, functions: Any, frame: Any, name: str) -> list[Any]:
    how, text = READS[name]
    if how == "expr":
        return _answer(frame.filter(functions.expr(text)).select("id"))
    if how == "string":
        return _answer(frame.filter(text).select("id"))
    return _answer(session.sql(text))


def _store(session: Any, name: str) -> list[Any]:
    session.sql("CREATE TABLE sc.ns.d (id INT, l TIMESTAMP_LTZ, k INT) USING iceberg")
    session.sql("INSERT INTO sc.ns.d SELECT id, l, 0 FROM src")
    session.sql(STORES[name])
    return _answer(session.sql("SELECT id, k FROM sc.ns.d"))


def measure(session: Any, functions: Any, cell: dict[str, Any], work: Path) -> list[Any]:
    try:
        frame = _seed(session, work)
        if cell["group"] == "read":
            return _read(session, functions, frame, cell["name"])
        return _store(session, cell["name"])
    except Exception as error:
        found = CLASS.search(str(error))
        return ["refused", found.group(1) if found else type(error).__name__]


def _spark(kind: str, warehouse: str) -> Any:
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.sc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sc.type", "hadoop")
        .config("spark.sql.catalog.sc.warehouse", warehouse)
    )
    if kind == "blt":
        builder = builder.config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main() -> int:
    from pyspark.sql import functions

    kind = sys.argv[sys.argv.index("--kind") + 1]
    stored = json.loads(ORACLE_PATH.read_text(encoding="utf-8")) if ORACLE_PATH.exists() else {}
    with tempfile.TemporaryDirectory() as warehouse:
        spark = _spark(kind, warehouse)
        found: dict[str, Any] = {}
        for name, cell in CELLS.items():
            if cell["session"] != kind:
                continue
            spark.conf.set("spark.sql.session.timeZone", cell["zone"])
            spark.conf.set("spark.sql.ansi.enabled", cell["ansi"])
            work = Path(warehouse) / "work" / name
            found[name] = {**cell, "spark": measure(spark, functions, cell, work)}
            spark.catalog.clearCache()
        version = spark.version
        spark.stop()
    if "--rewrite" in sys.argv:
        cells = {**stored.get("cells", {}), **found}
        recorded = {"spark_version": version, "cells": dict(sorted(cells.items()))}
        ORACLE_PATH.write_text(json.dumps(recorded, indent=1, sort_keys=True) + "\n", "utf-8")
        return 0
    drift = [n for n in found if stored["cells"].get(n, {}).get("spark") != found[n]["spark"]]
    print(json.dumps({"kind": kind, "drift": drift, "cells": len(found)}))
    return 1 if drift else 0


if __name__ == "__main__":
    raise SystemExit(main())
